import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MongoEventSink } from '../src/persist/mongo.js';
import {
  collectionName,
  collectionNamesForRange,
  formatUnits,
  toApprovalDocument,
  withAuthSource,
} from '../src/persist/mongoPartitions.js';
import { noopLogger } from '../src/util.js';

const token = { symbol: 'USDT', decimals: 18 };
const when = Date.UTC(2026, 11, 14);

function event(overrides = {}) {
  return {
    spender: '0x2222222222222222222222222222222222222222',
    owner: '0x1111111111111111111111111111111111111111',
    value: (2n ** 200n).toString(),
    blockNumber: 45_000_000,
    timestamp: Math.floor(when / 1000),
    transactionHash: '0xabc',
    logIndex: 3,
    ...overrides,
  };
}

function mockDb() {
  const writes = [];
  const indexes = [];
  let fail = false;
  return {
    writes,
    indexes,
    failNext() {
      fail = true;
    },
    collection(name) {
      return {
        async createIndexes(specs) {
          indexes.push({ name, specs });
        },
        async bulkWrite(ops, options) {
          if (fail) {
            fail = false;
            throw new Error('mongo timeout mongodb://user:secret@localhost/db');
          }
          writes.push({ name, ops, options });
          return { ok: 1 };
        },
      };
    },
  };
}

test('formats uint256 amounts and builds the approval document', () => {
  assert.equal(formatUnits('1000000000000000000', 18), '1');
  assert.equal(formatUnits('1500000000000000000', 18), '1.5');
  assert.equal(formatUnits('1', 18), '0.000000000000000001');
  assert.equal(formatUnits('0', 18), '0');
  const doc = toApprovalDocument(event(), token);
  assert.equal(doc.amount, (2n ** 200n).toString());
  assert.equal(typeof doc.amount, 'string');
  assert.equal(doc.amountDecimal, formatUnits(doc.amount, 18));
  assert.ok(doc.timestamp instanceof Date);
  assert.equal(doc.timestamp.toISOString(), '2026-12-14T00:00:00.000Z');
  assert.equal(doc.blockNumber, 45_000_000);
  assert.deepEqual(
    Object.keys(doc),
    ['spender', 'owner', 'amount', 'blockNumber', 'timestamp', 'timestampSource', 'transactionHash', 'logIndex', 'amountDecimal'],
  );
});

test('names monthly, weekly, and single collections', () => {
  assert.equal(collectionName({ symbol: 'USDT', timestamp: new Date(when), partition: 'monthly' }), 'USDT_2026_12');
  assert.equal(collectionName({ symbol: 'US DC', timestamp: null, partition: 'monthly' }), 'US_DC_undated');
  assert.equal(collectionName({ symbol: 'BTCB', partition: 'none' }), 'BTCB');
  const newYear = new Date(Date.UTC(2021, 0, 1));
  assert.equal(collectionName({ symbol: 'USDT', timestamp: newYear, partition: 'weekly' }), 'USDT_2020_w53');
  assert.deepEqual(collectionNamesForRange({
    symbol: 'DAI',
    from: new Date(Date.UTC(2026, 10, 15)),
    to: new Date(Date.UTC(2027, 0, 2)),
    partition: 'monthly',
  }), ['DAI_2026_11', 'DAI_2026_12', 'DAI_2027_01']);
  assert.equal(withAuthSource('mongodb://localhost:27017', 'admin'), 'mongodb://localhost:27017?authSource=admin');
  assert.equal(
    withAuthSource('mongodb://localhost:27017/?authSource=other', 'admin'),
    'mongodb://localhost:27017/?authSource=other',
  );
});

test('flushes bounded batches and retries an unacknowledged batch', async () => {
  const db = mockDb();
  const sink = new MongoEventSink({
    db,
    partition: 'monthly',
    batchSize: 2,
    flushMs: 60_000,
    logger: noopLogger,
  });
  await sink.open();
  for (let i = 0; i < 5; i += 1) {
    await sink.writeEvent(event({ logIndex: i, transactionHash: `0x${i}` }), token);
    assert.ok(sink.pendingCount() < 2);
  }
  assert.equal(db.writes.length, 2);
  assert.equal(db.writes[0].ops.length, 2);
  assert.equal(db.writes[0].options.ordered, false);
  assert.equal(db.writes[0].name, 'USDT_2026_12');
  assert.equal(db.writes[0].ops[0].updateOne.upsert, true);
  assert.deepEqual(db.writes[0].ops[0].updateOne.filter, {
    transactionHash: '0x0',
    logIndex: 0,
  });
  assert.equal(db.indexes.length, 1);
  assert.equal(db.indexes[0].specs.some((spec) => spec.unique && spec.name === 'uniq_tx_log'), true);
  db.failNext();
  await assert.rejects(() => sink.flush(), /mongo timeout/);
  assert.equal(sink.pendingCount(), 1);
  await sink.flush();
  assert.equal(sink.pendingCount(), 0);
  assert.equal(db.writes.at(-1).ops.length, 1);
  await sink.close();
});

test('a time flush does not wait for the batch to fill', async () => {
  const db = mockDb();
  const sink = new MongoEventSink({
    db,
    partition: 'none',
    batchSize: 100,
    flushMs: 20,
    logger: noopLogger,
  });
  await sink.writeEvent(event(), { symbol: 'WBNB', decimals: 18 });
  assert.equal(db.writes.length, 0);
  await new Promise((resolve) => {
    setTimeout(resolve, 60);
  });
  assert.equal(db.writes.length, 1);
  assert.equal(db.writes[0].name, 'WBNB');
  await sink.close();
  assert.equal(db.writes.length, 1);
});
