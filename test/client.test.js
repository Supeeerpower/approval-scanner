import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RpcClient } from '../src/rpc/client.js';
import { EndpointRotator } from '../src/rpc/rotator.js';
import { captureLogger, createMockFetch, fastClock } from './helpers.js';

function clientFor(urls, handler, clock, overrides = {}) {
  const logs = captureLogger();
  const { fetchImpl } = createMockFetch(handler);
  const rotator = new EndpointRotator({
    urls,
    maxRps: 1_000_000,
    globalMaxRps: 1_000_000,
    maxConcurrent: 2,
    maxAttempts: overrides.maxAttempts ?? 3,
    backoffBaseMs: 500,
    backoffCapMs: 30_000,
    circuitFailureThreshold: 3,
    circuitCooldownMs: 5_000,
    rateLimitCooldownMs: 1_000,
    now: clock.now,
    sleep: clock.sleep,
    random: () => 0,
    logger: logs.logger,
  });
  const client = new RpcClient({
    rotator,
    fetchImpl,
    timeoutMs: 1_000,
    maxBodyBytes: overrides.maxBodyBytes ?? 1024,
    logger: logs.logger,
  });
  return { client, rotator, logs };
}

test('response bodies above the cap shrink the range and hide the project id', async () => {
  const secret = 'super-secret-project';
  const clock = fastClock();
  const { client, rotator, logs } = clientFor(
    [`https://bsc-mainnet.infura.io/v3/${secret}`],
    async () => ({ result: { padding: 'x'.repeat(200) } }),
    clock,
    { maxBodyBytes: 32, maxAttempts: 2 },
  );
  await assert.rejects(
    () => client.getLogs({ address: '0x1', fromBlock: 1, toBlock: 2, topics: ['0xabc'] }),
    (error) => error.classification?.shrink === true,
  );
  assert.equal(rotator.stats()[0].failures, 0);
  assert.equal(logs.text().includes(secret), false);
});

test('network errors are retried without logging the endpoint path', async () => {
  const secret = 'super-secret-project';
  const clock = fastClock();
  const { client, logs } = clientFor(
    [`https://bsc-mainnet.infura.io/v3/${secret}`],
    async () => {
      throw new Error(`connect failed https://bsc-mainnet.infura.io/v3/${secret}`);
    },
    clock,
    { maxAttempts: 2 },
  );
  await assert.rejects(
    () => client.call('eth_chainId', []),
    (error) => error.message === 'network_error',
  );
  assert.equal(logs.text().includes(secret), false);
});

test('a rate-limited endpoint rotates to the next key', async () => {
  const clock = fastClock();
  const seen = [];
  const { client, rotator } = clientFor(
    ['https://rpc.test/a', 'https://rpc.test/b'],
    async ({ url }) => {
      seen.push(url);
      if (url.endsWith('/a')) {
        return { status: 429, payload: { error: 'slow down' }, headers: { 'retry-after': '1', 'content-type': 'application/json' } };
      }
      return { result: '0x38' };
    },
    clock,
  );
  const response = await client.call('eth_chainId', []);
  assert.equal(response.result, '0x38');
  assert.equal(rotator.stats()[0].rateLimits, 1);
  assert.equal(rotator.stats()[1].successes, 1);
  assert.deepEqual(seen.map((url) => url.slice(-1)), ['a', 'b']);
});
