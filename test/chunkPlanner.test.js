import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  confirmedHead,
  growChunkSize,
  nextChunk,
  noteChunkResult,
  planRange,
  shrinkChunkSize,
} from '../src/scan/chunkPlanner.js';

const limits = {
  minChunkSize: 10,
  maxChunkSize: 400,
  proactiveShrinkAt: 8000,
  growBelow: 500,
};

test('nextChunk returns one window and includes block zero', () => {
  assert.deepEqual(nextChunk(-1, 100, 2000), { fromBlock: 0, toBlock: 100 });
  assert.deepEqual(nextChunk(0, 50_000_000, 2000), { fromBlock: 1, toBlock: 2000 });
  assert.equal(nextChunk(10, 10, 5), null);
});

test('planRange splits a small span and refuses a huge materialization', () => {
  assert.deepEqual(planRange(1, 10, 3), [
    { fromBlock: 1, toBlock: 3 },
    { fromBlock: 4, toBlock: 6 },
    { fromBlock: 7, toBlock: 9 },
    { fromBlock: 10, toBlock: 10 },
  ]);
  assert.deepEqual(planRange(10, 10, 5), [{ fromBlock: 10, toBlock: 10 }]);
  assert.deepEqual(planRange(5, 4, 1), []);
  assert.throws(() => planRange(0, 50_000_000, 10), /nextChunk/);
  assert.throws(() => nextChunk(0, 10, 0), /chunkSize/);
});

test('chunk size shrinks, grows, and adapts after quiet windows', () => {
  assert.equal(shrinkChunkSize(2000, 10), 1000);
  assert.equal(shrinkChunkSize(11, 10), 10);
  assert.equal(shrinkChunkSize(10, 10), 10);
  assert.equal(growChunkSize(1000, 2000), 2000);
  assert.equal(growChunkSize(1500, 2000), 2000);
  let plan = { chunkSize: 100, smallStreak: 0 };
  plan = noteChunkResult(plan, 10, limits);
  assert.equal(plan.chunkSize, 100);
  assert.equal(plan.smallStreak, 1);
  plan = noteChunkResult(plan, 10, limits);
  assert.equal(plan.chunkSize, 200);
  assert.equal(plan.smallStreak, 0);
  plan = noteChunkResult(plan, 9000, limits);
  assert.equal(plan.chunkSize, 100);
  assert.equal(plan.smallStreak, 0);
});

test('walking a multi-million-block span keeps one window at a time', () => {
  const start = 149268;
  const end = 20_000_000;
  const chunkSize = 2000;
  let cursor = start - 1;
  let steps = 0;
  let last = null;
  while (cursor < end) {
    const chunk = nextChunk(cursor, end, chunkSize);
    last = chunk;
    cursor = chunk.toBlock;
    steps += 1;
  }
  assert.equal(last.toBlock, end);
  assert.equal(steps, Math.ceil((end - start + 1) / chunkSize));
});

test('confirmed head stays behind the tip', () => {
  assert.equal(confirmedHead(100, 15), 85);
  assert.equal(confirmedHead(10, 15), 0);
  assert.equal(confirmedHead(15, 15), 0);
});
