import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RpcError } from '../src/rpc/errors.js';
import {
  EndpointRotator,
  IntervalLimiter,
  Semaphore,
  computeBackoffMs,
} from '../src/rpc/rotator.js';
import { fastClock } from './helpers.js';

function rotator(urls, clock, overrides = {}) {
  return new EndpointRotator({
    urls,
    maxRps: 1_000_000,
    globalMaxRps: 1_000_000,
    maxConcurrent: overrides.maxConcurrent ?? 2,
    maxAttempts: overrides.maxAttempts ?? 4,
    backoffBaseMs: 500,
    backoffCapMs: 30_000,
    circuitFailureThreshold: overrides.circuitFailureThreshold ?? 2,
    circuitCooldownMs: 5_000,
    rateLimitCooldownMs: 1_000,
    now: clock.now,
    sleep: clock.sleep,
    random: clock.random,
    logger: overrides.logger,
  });
}

test('backoff grows exponentially and stays inside the cap', () => {
  assert.equal(computeBackoffMs(1, 500, 30_000, () => 0), 500);
  assert.equal(computeBackoffMs(1, 500, 30_000, () => 1), 600);
  assert.equal(computeBackoffMs(3, 100, 10_000, () => 0), 400);
  assert.equal(computeBackoffMs(3, 100, 10_000, () => 1), 480);
  assert.equal(computeBackoffMs(20, 500, 30_000, () => 1), 30_000);
});

test('rate limiter spaces requests', async () => {
  const clock = fastClock();
  const limiter = new IntervalLimiter(10, { now: clock.now, sleep: clock.sleep });
  await limiter.acquire();
  await limiter.acquire();
  await limiter.acquire();
  assert.deepEqual(clock.sleeps, [100, 100]);
});

test('semaphore admits one holder at a time', async () => {
  const sem = new Semaphore(1);
  let active = 0;
  let maxActive = 0;
  let releaseFirst;
  const gate = new Promise((resolve) => {
    releaseFirst = resolve;
  });
  const first = (async () => {
    await sem.acquire();
    active += 1;
    maxActive = Math.max(maxActive, active);
    await gate;
    active -= 1;
    sem.release();
  })();
  await Promise.resolve();
  let secondStarted = false;
  const second = sem.acquire().then(() => {
    secondStarted = true;
    active += 1;
    maxActive = Math.max(maxActive, active);
    active -= 1;
    sem.release();
  });
  await Promise.resolve();
  assert.equal(secondStarted, false);
  assert.equal(active, 1);
  releaseFirst();
  await first;
  await second;
  assert.equal(maxActive, 1);
});

test('least-recently-used rotation walks the endpoints', async () => {
  const clock = fastClock();
  const rot = rotator(['https://rpc.test/0', 'https://rpc.test/1', 'https://rpc.test/2'], clock);
  const order = [];
  for (let i = 0; i < 6; i += 1) {
    order.push(await rot.request(async (endpoint) => endpoint.label));
  }
  assert.deepEqual(order, [
    'rpc.test#0',
    'rpc.test#1',
    'rpc.test#2',
    'rpc.test#0',
    'rpc.test#1',
    'rpc.test#2',
  ]);
});

test('a failing endpoint is isolated and a healthy one still serves', async () => {
  const clock = fastClock();
  const rot = rotator(
    ['https://rpc.test/bad', 'https://rpc.test/good'],
    clock,
    { circuitFailureThreshold: 1, maxAttempts: 3 },
  );
  const value = await rot.request(async (endpoint) => {
    if (endpoint.url.endsWith('/bad')) {
      throw new RpcError('http_500', { retryable: true, reason: 'upstream', status: 500 });
    }
    return endpoint.label;
  });
  assert.equal(value, 'rpc.test#1');
  const stats = rot.stats();
  assert.equal(stats[0].circuitOpens, 1);
  assert.equal(stats[1].successes, 1);
  assert.equal(clock.sleeps.filter((ms) => ms >= 50).length, 0);
});

test('one endpoint backs off between retries', async () => {
  const clock = fastClock();
  const rot = rotator(['https://rpc.test/only'], clock, {
    circuitFailureThreshold: 10,
    maxAttempts: 3,
  });
  await assert.rejects(() => rot.request(async () => {
    throw new RpcError('http_500', { retryable: true, reason: 'upstream' });
  }));
  assert.deepEqual(clock.sleeps.filter((ms) => ms >= 100), [500, 1000]);
});

test('range errors do not open the circuit', async () => {
  const clock = fastClock();
  const rot = rotator(['https://rpc.test/only'], clock, { maxAttempts: 3 });
  await assert.rejects(() => rot.request(async () => {
    throw new RpcError('too many results', { shrink: true, reason: 'range_too_large' });
  }));
  const stats = rot.stats()[0];
  assert.equal(stats.failures, 0);
  assert.equal(stats.circuitOpens, 0);
  assert.equal(stats.requests, 1);
});
