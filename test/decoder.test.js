import assert from 'node:assert/strict';
import { test } from 'node:test';
import { getAddress, id } from 'ethers';
import { APPROVAL_TOPIC, decodeApprovalLog } from '../src/scan/decoder.js';
import { makeApprovalLog, topicMatchesApproval } from './helpers.js';

const token = '0x55d398326f99059fF775485246999027B3197955';
const meta = {
  chainId: 56,
  address: token,
  symbol: 'USDT',
  name: 'BSC-USD',
};

test('approval topic matches the canonical signature', () => {
  assert.equal(topicMatchesApproval(), APPROVAL_TOPIC);
  assert.equal(id('Approval(address,address,uint256)'), APPROVAL_TOPIC);
});

test('decodes owner, spender, and a uint256 above the safe integer range', () => {
  const value = (2n ** 200n) + 17n;
  const decoded = decodeApprovalLog(makeApprovalLog({
    token,
    owner: '0x1111111111111111111111111111111111111111',
    spender: '0x2222222222222222222222222222222222222222',
    value,
    blockNumber: 12_345_678,
    logIndex: 7,
    transactionHash: '0xABCDEF',
  }), meta);
  assert.equal(decoded.owner, getAddress('0x1111111111111111111111111111111111111111'));
  assert.equal(decoded.spender, getAddress('0x2222222222222222222222222222222222222222'));
  assert.equal(decoded.value, value.toString(10));
  assert.equal(decoded.blockNumber, 12_345_678);
  assert.equal(decoded.logIndex, 7);
  assert.equal(decoded.transactionHash, '0xabcdef');
  assert.equal(decoded.symbol, 'USDT');
  assert.equal(decoded.chainId, 56);
  assert.equal(decoded.timestamp, null);
});

test('decodes a zero value and log index zero', () => {
  const decoded = decodeApprovalLog(makeApprovalLog({ value: 0n, logIndex: 0 }), meta);
  assert.equal(decoded.value, '0');
  assert.equal(decoded.logIndex, 0);
});

test('skips removed logs, wrong topics, and other tokens', () => {
  assert.equal(decodeApprovalLog(makeApprovalLog({ removed: true }), meta), null);
  const wrong = makeApprovalLog({});
  wrong.topics = [`0x${'11'.repeat(32)}`, wrong.topics[1], wrong.topics[2]];
  assert.equal(decodeApprovalLog(wrong, meta), null);
  const other = makeApprovalLog({ token: '0x0000000000000000000000000000000000000001' });
  assert.equal(decodeApprovalLog(other, meta), null);
  const missing = makeApprovalLog({});
  missing.data = '0x';
  assert.equal(decodeApprovalLog(missing, meta), null);
});
