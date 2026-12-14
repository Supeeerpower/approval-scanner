import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readFile } from 'node:fs/promises';
import { getAddress } from 'ethers';

const required = {
  USDT: '0x55d398326f99059fF775485246999027B3197955',
  USDC: '0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d',
  WBNB: '0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c',
  BTCB: '0x7130d2A12B9BCbFAe4f2634d864A1Ee1Ce3Ead9c',
  DAI: '0x1aF3f329E8BE154074D8769D1fFa4Ee0270eD6a4',
};

test('default config lists the canonical BSC tokens and a disabled WBTC slot', async () => {
  const file = JSON.parse(await readFile(new URL('../config.json', import.meta.url), 'utf8'));
  for (const [symbol, address] of Object.entries(required)) {
    const token = file.tokens.find((item) => item.symbol === symbol && item.enabled !== false);
    assert.ok(token, symbol);
    assert.equal(getAddress(token.address), getAddress(address));
    assert.equal(token.decimals, 18);
  }
  const wbtc = file.tokens.find((item) => item.symbol === 'WBTC');
  assert.equal(wbtc.enabled, false);
  assert.equal(wbtc.address, '');
  assert.equal(file.mongo.partition, 'monthly');
  assert.equal(file.mongo.uri, undefined);
});
