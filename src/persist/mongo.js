import { noopLogger } from '../util.js';
import {
  collectionName,
  redactMongoMessage,
  toApprovalDocument,
} from './mongoPartitions.js';

// Monthly collections (USDT_2026_12) keep each token's indexes bounded on one
// MongoDB node. A re-scan upserts on (transactionHash, logIndex), and the
// block checkpoint moves only after bulkWrite acknowledges.

export const SCANNER_STATE_ID = 'global';
export const SCANNER_STATE_COLLECTION = 'scanner_state';

const INDEXES = [
  { key: { transactionHash: 1, logIndex: 1 }, name: 'uniq_tx_log', unique: true },
  { key: { owner: 1, blockNumber: 1 }, name: 'owner_block' },
  { key: { spender: 1, blockNumber: 1 }, name: 'spender_block' },
  { key: { blockNumber: 1 }, name: 'block_number' },
  { key: { timestamp: 1 }, name: 'timestamp' },
];

export class MongoEventSink {
  constructor({
    uri = '',
    database = 'bsc_approvals',
    partition = 'monthly',
    collectionPattern,
    batchSize = 500,
    flushMs = 2000,
    db = null,
    now = Date.now,
    logger = noopLogger,
  } = {}) {
    if (!Number.isInteger(batchSize) || batchSize < 1) {
      throw new Error('mongo batchSize must be a positive integer');
    }
    if (!Number.isInteger(flushMs) || flushMs < 0) {
      throw new Error('mongo flushMs must be a non-negative integer');
    }
    this.uri = uri;
    this.database = database;
    this.partition = partition;
    this.collectionPattern = collectionPattern;
    this.batchSize = batchSize;
    this.flushMs = flushMs;
    this.db = db;
    this.now = now;
    this.logger = logger;
    this.client = null;
    this.buckets = new Map();
    this.indexed = new Set();
    this.timer = null;
    this.flushing = null;
  }

  async loadState() {
    const doc = await this.db.collection(SCANNER_STATE_COLLECTION).findOne({ _id: SCANNER_STATE_ID });
    if (!doc || !Number.isInteger(doc.lastCompletedBlock) || doc.lastCompletedBlock < 0) return null;
    return {
      lastCompletedBlock: doc.lastCompletedBlock,
      chunkSize: Number.isInteger(doc.chunkSize) && doc.chunkSize > 0 ? doc.chunkSize : null,
    };
  }

  async saveState({ chainId, lastCompletedBlock, chunkSize }) {
    await this.db.collection(SCANNER_STATE_COLLECTION).updateOne(
      { _id: SCANNER_STATE_ID },
      {
        $set: {
          chainId,
          lastCompletedBlock,
          chunkSize,
          updatedAt: new Date(),
        },
      },
      { upsert: true },
    );
  }

  async clearState() {
    await this.db.collection(SCANNER_STATE_COLLECTION).deleteOne({ _id: SCANNER_STATE_ID });
  }

  async maxObservedBlock(tokens) {
    return maxBlockInCollections(this.db, tokens.map((token) => token.symbol));
  }

  async open() {
    if (this.db) return;
    if (!this.uri) throw new Error('MONGODB_URI is required. See .env.example.');
    const { MongoClient } = await import('mongodb');
    this.client = new MongoClient(this.uri, {
      maxPoolSize: 4,
      serverSelectionTimeoutMS: 10_000,
    });
    try {
      await this.client.connect();
    } catch (error) {
      await this.client.close().catch(() => {});
      this.client = null;
      throw new Error(`MongoDB connection failed: ${redactMongoMessage(error.message)}`);
    }
    this.db = this.client.db(this.database);
  }

  pendingCount() {
    let count = 0;
    for (const bucket of this.buckets.values()) count += bucket.docs.length;
    return count;
  }

  async writeEvent(event, token) {
    const doc = toApprovalDocument(event, token);
    const name = collectionName({
      symbol: token.symbol,
      timestamp: doc.timestamp,
      partition: this.partition,
      pattern: this.collectionPattern,
    });
    let bucket = this.buckets.get(name);
    if (!bucket) {
      bucket = { docs: [], startedAt: this.now() };
      this.buckets.set(name, bucket);
    }
    bucket.docs.push(doc);
    if (bucket.docs.length >= this.batchSize || this.#aged(bucket)) {
      await this.flush();
      return;
    }
    this.#schedule();
  }

  async flush() {
    if (this.flushing) return this.flushing;
    this.flushing = this.#flushAll().finally(() => {
      this.flushing = null;
    });
    return this.flushing;
  }

  async close() {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    try {
      await this.flush();
    } finally {
      if (this.client) {
        await this.client.close();
        this.client = null;
        this.db = null;
      }
    }
  }

  #aged(bucket) {
    return this.flushMs === 0 || (this.now() - bucket.startedAt) >= this.flushMs;
  }

  #schedule() {
    if (this.flushMs <= 0 || this.timer) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      this.flush().catch((error) => {
        this.logger.error({ err: redactMongoMessage(error.message) }, 'mongo time flush failed');
      });
    }, this.flushMs);
    this.timer.unref?.();
  }

  async #flushAll() {
    let documents = 0;
    const names = [...this.buckets.keys()];
    for (const name of names) documents += await this.#flushBucket(name);
    return documents;
  }

  async #flushBucket(name) {
    const bucket = this.buckets.get(name);
    if (!bucket?.docs.length) {
      this.buckets.delete(name);
      return 0;
    }
    const docs = bucket.docs.splice(0, bucket.docs.length);
    try {
      await this.#ensureIndexes(name);
      const ops = docs.map((doc) => ({
        updateOne: {
          filter: { transactionHash: doc.transactionHash, logIndex: doc.logIndex },
          update: { $setOnInsert: doc },
          upsert: true,
        },
      }));
      await this.db.collection(name).bulkWrite(ops, { ordered: false });
      if (bucket.docs.length === 0) this.buckets.delete(name);
      this.logger.info({ collection: name, documents: docs.length }, 'mongo batch acknowledged');
      return docs.length;
    } catch (error) {
      bucket.docs = docs.concat(bucket.docs);
      this.buckets.set(name, bucket);
      throw error;
    }
  }

  async #ensureIndexes(name) {
    if (this.indexed.has(name)) return;
    await this.db.collection(name).createIndexes(INDEXES);
    this.indexed.add(name);
  }
}

export async function maxBlockInCollections(db, symbols) {
  const listed = await db.listCollections({}, { nameOnly: true }).toArray();
  let max = null;
  for (const entry of listed) {
    const name = entry?.name;
    if (!name || name === SCANNER_STATE_COLLECTION) continue;
    if (!symbols.some((symbol) => name === symbol || name.startsWith(`${symbol}_`))) continue;
    const doc = await db.collection(name).findOne(
      {},
      { sort: { blockNumber: -1 }, projection: { blockNumber: 1 } },
    );
    if (!doc || !Number.isInteger(doc.blockNumber)) continue;
    if (max == null || doc.blockNumber > max) max = doc.blockNumber;
  }
  return max;
}
