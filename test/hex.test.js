import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fromHex, toHex } from '../src/hex.js';

test('hex quantities round-trip', () => {
  assert.equal(toHex(255), '0xff');
  assert.equal(toHex(0), '0x0');
  assert.equal(fromHex('0x38'), 56);
  assert.equal(fromHex('0x0'), 0);
  assert.equal(fromHex(12), 12);
});
