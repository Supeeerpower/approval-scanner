import assert from 'node:assert/strict';
import { test } from 'node:test';
import { maxBlockInCollections } from '../src/persist/mongo.js';
import { DEFAULT_START_BLOCK, resumeCursor } from '../src/scan/resume.js';
import { loadCheckpoint } from '../src/persist/checkpoint.js';
import { runScan } from '../src/scan/runner.js';
import { fromHex, toHex } from '../src/hex.js';
import {
  captureLogger,
  createMockFetch,
  fastClock,
  recordingMongo,
  removeDir,
  tempDir,
  testConfig,
} from './helpers.js';

test('resume prefers scanner state, then the highest stored block, then the default start', () => {
  assert.equal(DEFAULT_START_BLOCK, 149268);
  assert.equal(resumeCursor({ checkpointBlock: 200, maxObservedBlock: 400, startBlock: 149268 }), 200);
  assert.equal(resumeCursor({ maxObservedBlock: 400, startBlock: 149268 }), 400);
  assert.equal(resumeCursor({ startBlock: 149268 }), 149267);
  assert.equal(resumeCursor({}), 149267);
});

test('max block lookup reads one document per token partition', async () => {
  const blocks = {
    USDT_2026_11: 10,
    USDT_2026_12: 80,
    USDT_undated: 4,
    USDC_2026_12: 999,
    scanner_state: 1_000_000,
  };
  const db = {
    listCollections() {
      return { toArray: async () => Object.keys(blocks).map((name) => ({ name })) };
    },
    collection(name) {
      return {
        async findOne() {
          return { blockNumber: blocks[name] };
        },
      };
    },
  };
  assert.equal(await maxBlockInCollections(db, ['USDT']), 80);
  assert.equal(await maxBlockInCollections(db, ['USDT', 'USDC']), 999);
});

test('an empty database starts follow mode at block 149268', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const seen = [];
  const clock = fastClock();
  const { fetchImpl } = createMockFetch(async ({ body }) => {
    if (body.method === 'eth_chainId') return { result: '0x38' };
    if (body.method === 'eth_blockNumber') return { result: toHex(149_400) };
    if (body.method === 'eth_getLogs') {
      seen.push(fromHex(body.params[0].fromBlock));
      return { result: [] };
    }
    throw new Error(body.method);
  });
  await runScan({
    mode: 'follow',
    config: testConfig(dir, { confirmations: 0, chunkSize: 5_000 }),
    logger: captureLogger().logger,
    fetchImpl,
    mongoSink: recordingMongo(),
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
    stopAfterChunks: 1,
  });
  assert.equal(seen[0], 149268);
  const checkpoint = await loadCheckpoint(`${dir}/checkpoint.json`, 56);
  assert.equal(checkpoint.lastCompletedBlock, 149400);
});

test('scanner_state outranks a lower observed block', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const seen = [];
  const clock = fastClock();
  const { fetchImpl } = createMockFetch(async ({ body }) => {
    if (body.method === 'eth_chainId') return { result: '0x38' };
    if (body.method === 'eth_blockNumber') return { result: toHex(1_000) };
    if (body.method === 'eth_getLogs') {
      seen.push(fromHex(body.params[0].fromBlock));
      assert.equal(body.params[0].address.length, 2);
      return { result: [] };
    }
    throw new Error(body.method);
  });
  await runScan({
    mode: 'scan',
    config: testConfig(dir, {
      confirmations: 0,
      chunkSize: 10,
      tokens: [
        { symbol: 'USDT', address: '0x55d398326f99059fF775485246999027B3197955', decimals: 18 },
        { symbol: 'USDC', address: '0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d', decimals: 18 },
      ],
    }),
    logger: captureLogger().logger,
    fetchImpl,
    mongoSink: recordingMongo({ lastCompletedBlock: 200, maxObservedBlock: 50 }),
    fromBlock: 149268,
    toBlock: 209,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
  });
  assert.equal(seen[0], 201);
  assert.equal(seen.length, 1);
});
