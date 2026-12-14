import assert from 'node:assert/strict';
import { test } from 'node:test';
import { loadCheckpoint } from '../src/persist/checkpoint.js';
import { RpcError } from '../src/rpc/errors.js';
import { EndpointRotator } from '../src/rpc/rotator.js';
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

const token = '0x55d398326f99059fF775485246999027B3197955';

function rpcOk(body) {
  if (body.method === 'eth_chainId') return { result: '0x38' };
  if (body.method === 'eth_blockNumber') return { result: toHex(1_000) };
  if (body.method === 'eth_getLogs') {
    const from = fromHex(body.params[0].fromBlock);
    assert.equal(body.params[0].topics[0], APPROVAL_TOPIC);
    return {
      result: [makeApprovalLog({
        token,
        blockNumber: from,
        transactionHash: `0x${from.toString(16).padStart(64, '0')}`,
      })],
    };
  }
  throw new Error(body.method);
}

async function runFollowChunk(t, { handler, endpoints, quotaCooldownMs = 8_000 }) {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const clock = fastClock();
  const logs = captureLogger();
  const { fetchImpl } = createMockFetch(handler);
  const mongo = recordingMongo();
  const result = await runScan({
    mode: 'scan',
    config: testConfig(dir, {
      endpoints,
      chunkSize: 10,
      maxAttempts: 1,
      quotaCooldownMs,
      fetchTimestamps: false,
    }),
    logger: logs.logger,
    fetchImpl,
    mongoSink: mongo,
    fromBlock: 100,
    toBlock: 109,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
    maxChunkRetries: 0,
  });
  const checkpoint = await loadCheckpoint(`${dir}/checkpoint.json`, 56);
  return { result, logs, clock, checkpoint, mongo };
}

test('402 on one endpoint still commits the chunk on another', async (t) => {
  const seen = [];
  const outcome = await runFollowChunk(t, {
    endpoints: ['https://rpc.test/exhausted', 'https://rpc.test/healthy'],
    handler: async ({ url, body }) => {
      seen.push(`${url} ${body.method}`);
      if (url.endsWith('/exhausted') && body.method === 'eth_getLogs') {
        return { status: 402, payload: { message: 'Payment Required' } };
      }
      return rpcOk(body);
    },
  });
  assert.equal(outcome.checkpoint.lastCompletedBlock, 109);
  assert.equal(outcome.mongo.events.length, 1);
  assert.equal(outcome.logs.text().includes('Payment Required'), false);
  assert.match(outcome.logs.text(), /endpoint disabled/);
  assert.match(outcome.logs.text(), /rpc.test#0/);
  assert.equal(outcome.logs.text().includes('scan failed'), false);
});

test('401 invalid project id disables that endpoint and the scan continues', async (t) => {
  const outcome = await runFollowChunk(t, {
    endpoints: ['https://rpc.test/bad-key', 'https://rpc.test/good-key'],
    handler: async ({ url, body }) => {
      if (url.endsWith('/bad-key') && body.method === 'eth_getLogs') {
        return { status: 401, payload: { message: 'invalid project id' } };
      }
      return rpcOk(body);
    },
  });
  assert.equal(outcome.checkpoint.lastCompletedBlock, 109);
  assert.match(outcome.logs.text(), /endpoint_disabled/);
  assert.equal(outcome.mongo.events[0].symbol, 'USDT');
});

test('every endpoint returning 402 waits and then resumes', async (t) => {
  const clock = fastClock();
  let cooled = false;
  const originalSleep = clock.sleep;
  clock.sleep = async (ms, signal, options) => {
    if (ms >= 1_000) cooled = true;
    assert.equal(options?.unref, true);
    return originalSleep(ms, signal);
  };
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const logs = captureLogger();
  const { fetchImpl } = createMockFetch(async ({ body }) => {
    if (!cooled) return { status: 402, payload: 'Payment Required' };
    return rpcOk(body);
  });
  await runScan({
    mode: 'scan',
    config: testConfig(dir, {
      endpoints: ['https://rpc.test/a', 'https://rpc.test/b'],
      chunkSize: 10,
      maxAttempts: 1,
      quotaCooldownMs: 8_000,
      fetchTimestamps: false,
    }),
    logger: logs.logger,
    fetchImpl,
    mongoSink: recordingMongo(),
    fromBlock: 100,
    toBlock: 109,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
    maxChunkRetries: 0,
  });
  const checkpoint = await loadCheckpoint(`${dir}/checkpoint.json`, 56);
  assert.equal(checkpoint.lastCompletedBlock, 109);
  assert.ok(clock.sleeps.includes(8_000));
  assert.match(logs.text(), /all endpoints exhausted or disabled/);
  assert.match(logs.text(), /reenableAt/);
});

test('429 without Retry-After grows the per-endpoint cooldown', async () => {
  const clock = fastClock();
  const rot = new EndpointRotator({
    urls: ['https://rpc.test/only'],
    maxRps: 1_000_000,
    globalMaxRps: 1_000_000,
    maxConcurrent: 1,
    maxAttempts: 3,
    backoffBaseMs: 500,
    backoffCapMs: 30_000,
    circuitFailureThreshold: 10,
    circuitCooldownMs: 60_000,
    rateLimitCooldownMs: 2_000,
    quotaCooldownMs: 60_000,
    now: clock.now,
    sleep: clock.sleep,
    random: () => 0,
  });
  await assert.rejects(() => rot.request(async () => {
    throw new RpcError('rate_limited', {
      retryable: true,
      reason: 'rate_limited',
      retryAfterMs: null,
    });
  }));
  assert.deepEqual(clock.sleeps.filter((ms) => ms >= 1_000), [2_000, 4_000]);
});
