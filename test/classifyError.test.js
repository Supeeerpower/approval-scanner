import assert from 'node:assert/strict';
import { test } from 'node:test';
import { classifyRpcFailure, retryAfterMs, sanitizeMessage } from '../src/rpc/errors.js';

test('classifies range, rate limit, auth, and upstream failures', () => {
  assert.equal(classifyRpcFailure({
    code: -32005,
    message: 'query returned more than 10000 results',
  }).shrink, true);
  assert.equal(classifyRpcFailure({
    message: 'query timeout exceeded',
  }).reason, 'range_too_large');
  assert.equal(classifyRpcFailure({ status: 429, message: 'Too Many Requests' }).reason, 'rate_limited');
  assert.equal(classifyRpcFailure({ code: -32005, message: 'limit exceeded' }).suggestShrink, true);
  assert.equal(classifyRpcFailure({ status: 503 }).reason, 'upstream');
  assert.equal(classifyRpcFailure({ status: 401, message: 'invalid project id' }).reason, 'auth');
  assert.equal(classifyRpcFailure({ status: 401, message: 'invalid project id' }).retryable, true);
  assert.equal(classifyRpcFailure({ message: 'header not found' }).retryable, true);
});

test('retry-after parses seconds and dates, and messages lose URLs', () => {
  assert.equal(retryAfterMs('2', 1_000), 2000);
  assert.equal(retryAfterMs('not-a-date', 0), null);
  const cleaned = sanitizeMessage('failed https://bsc-mainnet.infura.io/v3/secret-project calling /v3/secret-project');
  assert.equal(cleaned.includes('secret-project'), false);
});
