import assert from 'node:assert/strict';
import { test } from 'node:test';
import { classifyRpcFailure, msUntilNextUtcMidnight, retryAfterMs, sanitizeMessage } from '../src/rpc/errors.js';

test('classifies range, rate limit, auth, and upstream failures', () => {
  assert.equal(classifyRpcFailure({
    code: -32005,
    message: 'query returned more than 10000 results',
  }).shrink, true);
  assert.equal(classifyRpcFailure({
    message: 'query timeout exceeded',
  }).reason, 'range_too_large');
  assert.equal(classifyRpcFailure({ status: 402, message: 'Payment Required' }).reason, 'quota_exhausted');
  assert.equal(classifyRpcFailure({
    message: 'daily request count exceeded',
  }).reason, 'quota_exhausted');
  assert.equal(classifyRpcFailure({
    code: -32005,
    message: 'project ID request rate exceeded',
  }).reason, 'quota_exhausted');
  assert.equal(classifyRpcFailure({ status: 429, message: 'Too Many Requests' }).reason, 'rate_limited');
  assert.equal(classifyRpcFailure({ status: 503 }).reason, 'upstream');
  assert.equal(classifyRpcFailure({ status: 401, message: 'invalid project id' }).reason, 'endpoint_disabled');
  assert.equal(classifyRpcFailure({ status: 401, message: 'invalid project id' }).isolate, true);
  assert.equal(classifyRpcFailure({ message: 'header not found' }).retryable, true);
});

test('retry-after parses seconds and dates, and messages lose URLs', () => {
  assert.equal(retryAfterMs('2', 1_000), 2000);
  assert.equal(retryAfterMs('not-a-date', 0), null);
  const cleaned = sanitizeMessage('failed https://bsc-mainnet.infura.io/v3/secret-project calling /v3/secret-project');
  assert.equal(cleaned.includes('secret-project'), false);
});

test('quota cooldown defaults to the next UTC midnight plus jitter', () => {
  const now = Date.UTC(2026, 11, 14, 23, 0, 0);
  assert.equal(msUntilNextUtcMidnight(now, () => 0), 60 * 60 * 1000);
  const jittered = msUntilNextUtcMidnight(now, () => 1);
  assert.equal(jittered, 60 * 60 * 1000 + 5_000);
});
