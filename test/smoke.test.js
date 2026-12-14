import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { ScanAbort } from '../src/util.js';
import { loadCheckpoint } from '../src/persist/checkpoint.js';
import { MongoEventSink } from '../src/persist/mongo.js';
import { runScan } from '../src/scan/runner.js';
import { fromHex, toHex } from '../src/hex.js';
import { APPROVAL_TOPIC } from '../src/scan/decoder.js';
import {
  captureLogger,
  createMockFetch,
  fastClock,
  makeApprovalLog,
  recordingMongo,
  removeDir,
  tempDir,
  testConfig,
} from './helpers.js';

function chainHandler(logsFor) {
  return async ({ body }) => {
    if (Array.isArray(body)) {
      return {
        payload: body.map((req) => ({
          jsonrpc: '2.0',
          id: req.id,
          result: {
            number: req.params[0],
            timestamp: toHex(Math.floor(Date.UTC(2026, 11, 14) / 1000)),
          },
        })),
      };
    }
    if (body.method === 'eth_chainId') return { result: '0x38' };
    if (body.method === 'eth_blockNumber') return { result: toHex(1_000) };
    if (body.method === 'eth_getLogs') {
      const filter = body.params[0];
      assert.equal(filter.topics[0], APPROVAL_TOPIC);
      const from = fromHex(filter.fromBlock);
      const to = fromHex(filter.toBlock);
      return { result: logsFor({ from, to, address: filter.address }) };
    }
    return { error: { code: -32601, message: `unknown ${body.method}` } };
  };
}

async function scan(t, { config, handler, mongo, overrides = {} }) {
  const logs = captureLogger();
  const clock = fastClock();
  const { fetchImpl, calls } = createMockFetch(handler);
  const result = await runScan({
    mode: 'scan',
    config,
    logger: logs.logger,
    fetchImpl,
    mongoSink: mongo,
    fromBlock: overrides.fromBlock ?? 100,
    toBlock: overrides.toBlock ?? 149,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
    maxChunkRetries: overrides.maxChunkRetries ?? 2,
    stopAfterChunks: overrides.stopAfterChunks,
    signal: overrides.signal,
  });
  return { result, calls, logs, clock };
}

test('historical scan writes mongo and resumes after the checkpoint', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const ranges = [];
  const handler = chainHandler(({ from, to, address }) => {
    ranges.push({ from, to, address });
    return [makeApprovalLog({
      token: address,
      blockNumber: from,
      logIndex: 0,
      transactionHash: `0x${from.toString(16).padStart(64, '0')}`,
      value: 1000n,
    })];
  });
  const mongo = recordingMongo();
  const config = testConfig(dir);
  await scan(t, { config, handler, mongo, overrides: { stopAfterChunks: 1, toBlock: 149 } });
  const checkpoint = await loadCheckpoint(join(dir, 'checkpoint.json'), 56);
  assert.equal(checkpoint.tokens[config.tokens[0].address.toLowerCase()].lastCompletedBlock, 124);
  assert.equal(mongo.events.length, 1);
  assert.equal(mongo.events[0].event.owner.toLowerCase(), '0x1111111111111111111111111111111111111111');
  assert.equal(mongo.flushes.length, 1);

  ranges.length = 0;
  const second = recordingMongo();
  await scan(t, { config, handler, mongo: second, overrides: { toBlock: 149 } });
  assert.equal(ranges[0].from, 125);
  assert.equal(second.events.length, 1);
});

test('the block checkpoint waits until Mongo acknowledges the batch', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const config = testConfig(dir, {
    fetchTimestamps: true,
    chunkSize: 10,
    mongo: { batchSize: 10, partition: 'monthly' },
  });
  const db = {
    writes: [],
    collection(name) {
      return {
        async createIndexes() {},
        async bulkWrite(ops) {
          const raw = await readFile(join(dir, 'checkpoint.json'), 'utf8').catch(() => '');
          assert.equal(raw.includes('lastCompletedBlock'), false);
          db.writes.push({ name, count: ops.length });
          return { ok: 1 };
        },
      };
    },
  };
  const mongo = new MongoEventSink({
    db,
    partition: 'monthly',
    batchSize: 10,
    flushMs: 60_000,
    logger: captureLogger().logger,
  });
  const handler = chainHandler(({ from, address }) => [makeApprovalLog({
    token: address,
    blockNumber: from,
    value: 10n ** 18n,
    transactionHash: `0x${from.toString(16).padStart(64, '0')}`,
  })]);
  await scan(t, {
    config,
    handler,
    mongo,
    overrides: { toBlock: 109, fromBlock: 100 },
  });
  const checkpoint = await loadCheckpoint(join(dir, 'checkpoint.json'), 56);
  assert.equal(checkpoint.tokens[config.tokens[0].address.toLowerCase()].lastCompletedBlock, 109);
  assert.equal(db.writes[0].name, 'USDT_2026_12');
  assert.ok(db.writes[0].count >= 1);
});

test('a mongo failure leaves the checkpoint where it was', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const config = testConfig(dir);
  const mongo = {
    async open() {},
    async writeEvent() {},
    async flush() {
      throw new Error('bulk write failed');
    },
    async close() {},
  };
  const handler = chainHandler(({ address, from }) => [makeApprovalLog({
    token: address,
    blockNumber: from,
  })]);
  await assert.rejects(() => scan(t, { config, handler, mongo, overrides: { toBlock: 110 } }), /bulk write failed/);
  await assert.rejects(() => readFile(join(dir, 'checkpoint.json'), 'utf8'), (error) => error.code === 'ENOENT');
});

test('optional ndjson is appended only for a committed chunk', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const config = testConfig(dir, { ndjson: true });
  const handler = chainHandler(({ address, from }) => [makeApprovalLog({
    token: address,
    blockNumber: from,
    value: 42n,
  })]);
  await scan(t, { config, handler, mongo: recordingMongo(), overrides: { toBlock: 109, fromBlock: 100 } });
  const text = await readFile(join(dir, 'approvals.ndjson'), 'utf8');
  const lines = text.trim().split('\n');
  assert.equal(lines.length, 1);
  const row = JSON.parse(lines[0]);
  assert.equal(row.value, '42');
  assert.equal(row.symbol, 'USDT');
});

test('endpoint secrets stay out of scan logs and a 429 rotates', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const secret = 'super-secret-project';
  const config = testConfig(dir, {
    endpoints: [
      `https://bsc-mainnet.infura.io/v3/${secret}`,
      'https://bsc-mainnet.infura.io/v3/other-project',
    ],
  });
  let hits = 0;
  const handler = async ({ url, body }) => {
    if (body.method === 'eth_getLogs' && url.includes(secret) && hits === 0) {
      hits += 1;
      return { status: 429, payload: { message: 'slow' }, headers: { 'content-type': 'application/json' } };
    }
    return chainHandler(({ address, from }) => [makeApprovalLog({ token: address, blockNumber: from })])({ body });
  };
  const logs = captureLogger();
  const clock = fastClock();
  const { fetchImpl } = createMockFetch(handler);
  await runScan({
    mode: 'scan',
    config,
    logger: logs.logger,
    fetchImpl,
    mongoSink: recordingMongo(),
    fromBlock: 100,
    toBlock: 109,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
    maxChunkRetries: 1,
  });
  assert.equal(logs.text().includes(secret), false);
  assert.equal(hits, 1);
});

test('oversized log queries shrink the chunk and then commit', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const config = testConfig(dir, { chunkSize: 40, minChunkSize: 5 });
  const spans = [];
  const handler = chainHandler(({ from, to, address }) => {
    const span = to - from + 1;
    spans.push(span);
    if (span > 15) {
      return null;
    }
    return [makeApprovalLog({ token: address, blockNumber: from })];
  });
  const wrapped = async (args) => {
    if (!Array.isArray(args.body) && args.body.method === 'eth_getLogs') {
      const filter = args.body.params[0];
      const span = fromHex(filter.toBlock) - fromHex(filter.fromBlock) + 1;
      if (span > 15) {
        return { error: { code: -32005, message: 'query returned more than 10000 results' } };
      }
    }
    return handler(args);
  };
  const mongo = recordingMongo();
  await scan(t, {
    config,
    handler: wrapped,
    mongo,
    overrides: { fromBlock: 100, toBlock: 139 },
  });
  assert.ok(spans.some((span) => span <= 15));
  assert.ok(mongo.events.length > 0);
  const checkpoint = await loadCheckpoint(join(dir, 'checkpoint.json'), 56);
  assert.equal(checkpoint.tokens[config.tokens[0].address.toLowerCase()].lastCompletedBlock, 139);
});

test('abort during getLogs does not write a checkpoint', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const config = testConfig(dir);
  const controller = new AbortController();
  const handler = async ({ body }) => {
    if (body.method === 'eth_getLogs') {
      controller.abort();
      throw Object.assign(new Error('aborted'), { name: 'AbortError' });
    }
    return chainHandler(() => [])({ body });
  };
  await assert.rejects(
    () => scan(t, { config, handler, mongo: recordingMongo(), overrides: { signal: controller.signal, toBlock: 120 } }),
    (error) => error instanceof ScanAbort,
  );
  await assert.rejects(() => readFile(join(dir, 'checkpoint.json'), 'utf8'), (error) => error.code === 'ENOENT');
});

test('follow mode catches up to the confirmed head and stops polling', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const config = testConfig(dir, { confirmations: 5, chunkSize: 20 });
  const blockCalls = [];
  const handler = async ({ body }) => {
    if (body.method === 'eth_blockNumber') {
      blockCalls.push(1);
      return { result: toHex(110) };
    }
    return chainHandler(({ address, from }) => [makeApprovalLog({ token: address, blockNumber: from })])({ body });
  };
  const logs = captureLogger();
  const clock = fastClock();
  const { fetchImpl } = createMockFetch(handler);
  await runScan({
    mode: 'follow',
    config,
    logger: logs.logger,
    fetchImpl,
    mongoSink: recordingMongo(),
    fromBlock: 100,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
    stopAfterPolls: 2,
  });
  const checkpoint = await loadCheckpoint(join(dir, 'checkpoint.json'), 56);
  assert.equal(checkpoint.tokens[config.tokens[0].address.toLowerCase()].lastCompletedBlock, 105);
  assert.equal(blockCalls.length, 2);
});
