import assert from 'node:assert/strict';
import { test } from 'node:test';
import { loadCheckpoint } from '../src/persist/checkpoint.js';
import { runScan } from '../src/scan/runner.js';
import {
  assignBlockTimestamps,
  interpolateTimestamp,
  refineAnchors,
} from '../src/scan/timestamps.js';
import { fromHex, toHex } from '../src/hex.js';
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

test('interpolation is monotonic, clamped, and exact on anchors', () => {
  const anchors = [
    { block: 100, time: 1_000 },
    { block: 110, time: 1_030 },
  ];
  assert.equal(interpolateTimestamp(100, anchors[0], anchors[1]), 1_000);
  assert.equal(interpolateTimestamp(110, anchors[0], anchors[1]), 1_030);
  assert.equal(interpolateTimestamp(105, anchors[0], anchors[1]), 1_015);
  assert.equal(interpolateTimestamp(90, anchors[0], anchors[1]), 1_000);
  assert.equal(interpolateTimestamp(120, anchors[0], anchors[1]), 1_030);
  const assigned = assignBlockTimestamps([100, 104, 105, 110], anchors);
  assert.equal(assigned.get(100).timestampSource, 'exact');
  assert.equal(assigned.get(110).timestampSource, 'exact');
  assert.equal(assigned.get(104).timestampSource, 'interpolated');
  assert.equal(assigned.get(105).timestamp, 1_015);
  let previous = 0;
  for (const block of [100, 104, 105, 110]) {
    assert.ok(assigned.get(block).timestamp >= previous);
    assert.ok(assigned.get(block).timestamp >= 1_000);
    assert.ok(assigned.get(block).timestamp <= 1_030);
    previous = assigned.get(block).timestamp;
  }
});

test('a large inconsistent gap fetches a midpoint and stops when the residual is small', async () => {
  const calls = [];
  const linear = await refineAnchors({
    fromBlock: 0,
    toBlock: 400,
    spacing: 50,
    fetchTimes: async (blocks) => {
      calls.push(blocks);
      return blocks.map((block) => ({ block, time: block * 3 }));
    },
  });
  assert.deepEqual(calls[0], [0, 400]);
  assert.equal(calls.length, 2);
  assert.equal(calls[1][0], 200);
  assert.equal(linear.anchors.length, 3);

  const splitCalls = [];
  const split = await refineAnchors({
    fromBlock: 0,
    toBlock: 40,
    spacing: 10,
    fetchTimes: async (blocks) => {
      splitCalls.push(...blocks);
      return blocks.map((block) => ({ block, time: block === 20 ? 0 : block }));
    },
  });
  assert.ok(splitCalls.includes(20));
  assert.ok(split.anchors.length > 2);
});

test('a block-time change inside the spacing limit still samples a midpoint', async () => {
  const calls = [];
  await refineAnchors({
    fromBlock: 1_000,
    toBlock: 1_100,
    spacing: 2_000,
    previousRate: 3,
    fetchTimes: async (blocks) => {
      calls.push(blocks);
      return blocks.map((block) => ({ block, time: 5_000 + block }));
    },
  });
  assert.deepEqual(calls[0], [1_000, 1_100]);
  assert.equal(calls[1][0], 1_050);
});

function header(block, time) {
  return {
    jsonrpc: '2.0',
    id: 1,
    result: { number: toHex(block), timestamp: toHex(time) },
  };
}

test('interpolate mode stamps a large chunk from two anchors and reuses the boundary', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  const batches = [];
  const { fetchImpl } = createMockFetch(async ({ body }) => {
    if (body.method === 'eth_chainId') return { result: '0x38' };
    if (body.method === 'eth_blockNumber') return { result: toHex(10_000) };
    if (Array.isArray(body)) {
      batches.push(body.map((call) => fromHex(call.params[0])));
      return {
        payload: body.map((call) => header(fromHex(call.params[0]), 1_700_000_000 + fromHex(call.params[0]))),
      };
    }
    if (body.method === 'eth_getLogs') {
      const from = fromHex(body.params[0].fromBlock);
      const to = fromHex(body.params[0].toBlock);
      const logs = [];
      for (let index = 0; index < 2_001; index += 1) {
        const block = from + (index % (to - from + 1));
        logs.push(makeApprovalLog({
          token,
          blockNumber: block,
          logIndex: index,
          transactionHash: `0x${index.toString(16).padStart(64, '0')}`,
        }));
      }
      return { result: logs };
    }
    throw new Error(body.method ?? 'batch');
  });
  const mongo = recordingMongo();
  const clock = fastClock();
  await runScan({
    mode: 'scan',
    config: testConfig(dir, {
      fetchTimestamps: true,
      timestampMode: 'interpolate',
      timestampAnchorSpacing: 2_000,
      chunkSize: 50,
    }),
    logger: captureLogger().logger,
    fetchImpl,
    mongoSink: mongo,
    fromBlock: 1_000,
    toBlock: 1_099,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
  });
  assert.equal(mongo.events.length, 2_001 * 2);
  assert.ok(mongo.events.every((entry) => entry.event.timestamp != null));
  assert.equal(batches[0].length, 2);
  assert.deepEqual(batches[1], [1_099]);
  const first = mongo.events.find((entry) => entry.event.blockNumber === 1_000);
  const middle = mongo.events.find((entry) => entry.event.blockNumber === 1_010);
  assert.equal(first.event.timestampSource, 'exact');
  assert.equal(middle.event.timestampSource, 'interpolated');
  assert.ok(middle.event.timestamp > first.event.timestamp);
});

test('timestamp mode none stores null timestamps and exact reads every event block', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  let blockReads = 0;
  const handler = async ({ body }) => {
    if (body.method === 'eth_chainId') return { result: '0x38' };
    if (body.method === 'eth_blockNumber') return { result: toHex(500) };
    if (Array.isArray(body)) {
      blockReads += body.length;
      return { payload: body.map((call) => header(fromHex(call.params[0]), 1_700_000_000)) };
    }
    if (body.method === 'eth_getLogs') {
      const from = fromHex(body.params[0].fromBlock);
      return {
        result: [100, 102, 104].map((offset, index) => makeApprovalLog({
          token,
          blockNumber: from + offset,
          logIndex: index,
          transactionHash: `0x${(from + index).toString(16).padStart(64, '0')}`,
        })),
      };
    }
    throw new Error('unexpected');
  };
  const none = recordingMongo();
  const clock = fastClock();
  await runScan({
    mode: 'scan',
    config: testConfig(dir, { fetchTimestamps: false, chunkSize: 20 }),
    logger: captureLogger().logger,
    fetchImpl: createMockFetch(handler).fetchImpl,
    mongoSink: none,
    fromBlock: 100,
    toBlock: 119,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
  });
  assert.equal(blockReads, 0);
  assert.ok(none.events.every((entry) => entry.event.timestamp == null));

  blockReads = 0;
  const exact = recordingMongo();
  await runScan({
    mode: 'scan',
    config: testConfig(dir, { fetchTimestamps: true, timestampMode: 'exact', chunkSize: 20 }),
    logger: captureLogger().logger,
    fetchImpl: createMockFetch(handler).fetchImpl,
    mongoSink: exact,
    fromBlock: 100,
    toBlock: 119,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
  });
  assert.equal(blockReads, 3);
  assert.ok(exact.events.every((entry) => entry.event.timestampSource === 'exact'));
});

test('follow mode does not poll the head while more than one chunk behind', async (t) => {
  const dir = await tempDir();
  t.after(() => removeDir(dir));
  let polls = 0;
  const { fetchImpl } = createMockFetch(async ({ body }) => {
    if (body.method === 'eth_chainId') return { result: '0x38' };
    if (body.method === 'eth_blockNumber') {
      polls += 1;
      return { result: toHex(10_000) };
    }
    if (body.method === 'eth_getLogs') return { result: [] };
    throw new Error(body.method);
  });
  const clock = fastClock();
  await runScan({
    mode: 'follow',
    config: testConfig(dir, { confirmations: 0, chunkSize: 100, fetchTimestamps: false }),
    logger: captureLogger().logger,
    fetchImpl,
    mongoSink: recordingMongo(),
    fromBlock: 100,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    progress: false,
    stopAfterChunks: 3,
  });
  const checkpoint = await loadCheckpoint(`${dir}/checkpoint.json`, 56);
  assert.equal(polls, 1);
  assert.equal(checkpoint.lastCompletedBlock, 399);
});
