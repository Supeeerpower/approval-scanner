import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { removeDir } from './helpers.js';

import { loadConfig, normalizeConfig } from '../src/config.js';

test('loads canonical tokens and keeps secrets in the environment', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'bsc-config-'));
  t.after(() => removeDir(dir));
  const secret = 'file-secret-password';
  await writeFile(join(dir, 'config.json'), JSON.stringify({
    chainId: 56,
    chunkSize: 2000,
    tokens: [
      {
        symbol: 'USDT',
        address: '0x55d398326f99059fF775485246999027B3197955',
      },
      { symbol: 'WBTC', address: '', enabled: false },
    ],
    mongo: { uri: `mongodb://user:${secret}@localhost:27017/admin`, database: 'custom_db' },
    endpoints: ['https://should-be-ignored.example/v3/nope'],
  }));
  const { config, warnings } = await loadConfig({
    cwd: dir,
    env: {
      INFURA_BSC_URLS: 'https://bsc-mainnet.infura.io/v3/env-project',
      INFURA_PROJECT_IDS: 'second-project',
      MONGODB_URI: 'mongodb://localhost:27017',
      MONGODB_AUTH_SOURCE: 'admin',
      CHUNK_SIZE: '25',
    },
    cli: {},
  });
  assert.equal(config.tokens.length, 1);
  assert.equal(config.tokens[0].symbol, 'USDT');
  assert.equal(config.tokens[0].decimals, 18);
  assert.equal(config.chunkSize, 25);
  assert.equal(config.mongo.database, 'custom_db');
  assert.equal(config.mongo.uri, 'mongodb://localhost:27017?authSource=admin');
  assert.equal(config.endpoints.length, 2);
  assert.equal(config.endpoints[1].includes('second-project'), true);
  assert.equal(warnings.join('\n').includes(secret), false);
  assert.equal(config.mongo.uri.includes(secret), false);
  assert.equal(warnings.some((warning) => warning.includes('MongoDB credentials')), true);
  assert.equal(warnings.some((warning) => warning.includes('endpoints')), true);
});

test('shipped config is readable from the repo root', async () => {
  const { config } = await loadConfig({
    cwd: fileURLToPath(new URL('..', import.meta.url)),
    env: { INFURA_PROJECT_IDS: 'example-project' },
    cli: {},
  });
  assert.equal(config.chainId, 56);
  assert.equal(config.mongo.partition, 'monthly');
  assert.equal(config.mongo.collectionPattern, '{symbol}_{yyyy}_{mm}');
  assert.equal(config.ndjson, false);
  assert.equal(config.fetchTimestamps, true);
  assert.equal(config.timestampMode, 'interpolate');
  assert.equal(config.pollIntervalMs, 12000);
  assert.equal(config.timestampAnchorSpacing, 2000);
  assert.equal(config.startBlock, 149268);
  assert.equal(config.logFilterMode, 'address_list');
  const symbols = config.tokens.map((token) => token.symbol);
  assert.deepEqual(symbols, ['USDT', 'USDC', 'WBNB', 'BTCB', 'DAI']);
});

test('rejects duplicate tokens and a bad partition', () => {
  assert.throws(() => normalizeConfig({
    tokens: [
      { symbol: 'USDT', address: '0x55d398326f99059fF775485246999027B3197955' },
      { symbol: 'USDT2', address: '0x55d398326f99059fF775485246999027B3197955' },
    ],
  }), /duplicate/);
  assert.throws(() => normalizeConfig({ mongo: { partition: 'daily' } }), /partition/);
  assert.throws(() => normalizeConfig({ logFilterMode: 'everything' }), /LOG_FILTER_MODE/);
});
