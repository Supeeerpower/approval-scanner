import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtemp, readFile, appendFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { OutputJournal } from '../src/persist/journal.js';
import { captureLogger, removeDir } from './helpers.js';

function sample(logIndex, extra = {}) {
  return {
    chainId: 56,
    token: '0x55d398326f99059fF775485246999027B3197955',
    symbol: 'USDT',
    name: 'BSC-USD',
    owner: '0x1111111111111111111111111111111111111111',
    spender: '0x2222222222222222222222222222222222222222',
    value: '1',
    blockNumber: 10,
    blockHash: null,
    transactionHash: `0x${String(logIndex).padStart(64, '0')}`,
    logIndex,
    timestamp: null,
    ...extra,
  };
}

async function makeJournal(t, sqlite = true) {
  const dir = await mkdtemp(join(tmpdir(), 'bsc-journal-'));
  t.after(() => removeDir(dir));
  const logs = captureLogger();
  const journal = new OutputJournal({ dataDir: dir, sqlite, logger: logs.logger });
  return { dir, journal, logs };
}

test('streams a chunk larger than the copy buffer and commits it', async (t) => {
  const { dir, journal } = await makeJournal(t, false);
  await journal.open(0);
  await journal.beginChunk();
  for (let i = 0; i < 80; i += 1) {
    await journal.writeEvent(sample(i, { name: 'n'.repeat(1500) }));
  }
  const bytes = await journal.commitChunk();
  await journal.close();
  const text = await readFile(join(dir, 'approvals.ndjson'), 'utf8');
  assert.equal(text.trim().split('\n').length, 80);
  assert.ok(bytes > 64 * 1024);
  assert.equal(text.includes('n'.repeat(1500)), true);
});

test('abort drops the partial chunk and a later open truncates a torn tail', async (t) => {
  const { dir, journal, logs } = await makeJournal(t, false);
  await journal.open(0);
  await journal.beginChunk();
  await journal.writeEvent(sample(1));
  await journal.abortChunk();
  await journal.close();
  const path = join(dir, 'approvals.ndjson');
  assert.equal(await readFile(path, 'utf8'), '');

  const again = new OutputJournal({ dataDir: dir, sqlite: false, logger: logs.logger });
  await again.open(0);
  await again.beginChunk();
  await again.writeEvent(sample(2));
  const committed = await again.commitChunk();
  await again.close();
  await appendFile(path, 'GARBAGE\n');
  const reopened = new OutputJournal({ dataDir: dir, sqlite: false, logger: logs.logger });
  const size = await reopened.open(committed);
  await reopened.close();
  const text = await readFile(path, 'utf8');
  assert.equal(size, committed);
  assert.equal(text.includes('GARBAGE'), false);
  assert.equal(text.trim().split('\n').length, 1);
});

test('sqlite ignores a repeated transaction and log index', async (t) => {
  const { dir, journal } = await makeJournal(t, true);
  await journal.open(0);
  await journal.beginChunk();
  await journal.writeEvent(sample(4));
  await journal.commitChunk();
  await journal.beginChunk();
  await journal.writeEvent(sample(4));
  await journal.commitChunk();
  await journal.close();
  const db = new DatabaseSync(join(dir, 'approvals.sqlite'));
  const row = db.prepare('SELECT COUNT(*) AS n FROM approvals').get();
  db.close();
  assert.equal(Number(row.n), 1);
});
