import { open, mkdir, stat, truncate, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { writeFull, writeFullAt } from './atomic.js';
import { cleanupTempFiles } from './checkpoint.js';
import { noopLogger } from '../util.js';

const COPY_BUFFER = 64 * 1024;

const SCHEMA = `
CREATE TABLE IF NOT EXISTS approvals (
  chain_id INTEGER NOT NULL,
  token TEXT NOT NULL,
  symbol TEXT,
  name TEXT,
  owner TEXT NOT NULL,
  spender TEXT NOT NULL,
  value TEXT NOT NULL,
  block_number INTEGER NOT NULL,
  block_hash TEXT,
  transaction_hash TEXT NOT NULL,
  log_index INTEGER NOT NULL,
  timestamp INTEGER,
  PRIMARY KEY (transaction_hash, log_index)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_approvals_token_block ON approvals(token, block_number);
CREATE INDEX IF NOT EXISTS idx_approvals_owner ON approvals(owner);
CREATE INDEX IF NOT EXISTS idx_approvals_spender ON approvals(spender);
`;

export class OutputJournal {
  constructor({ dataDir, sqlite = true, logger = noopLogger }) {
    this.dataDir = dataDir;
    this.ndjsonPath = join(dataDir, 'approvals.ndjson');
    this.sqlitePath = join(dataDir, 'approvals.sqlite');
    this.sqliteEnabled = sqlite;
    this.logger = logger;
    this.bytes = 0;
    this.fh = null;
    this.db = null;
    this.insert = null;
    this.tmpPath = null;
    this.tmpFh = null;
    this.tmpBytes = 0;
    this.inChunk = false;
    this.txnOpen = false;
  }

  async open(checkpointBytes) {
    await mkdir(this.dataDir, { recursive: true });
    await cleanupTempFiles(this.dataDir);
    const expected = checkpointBytes ?? 0;
    let size = 0;
    try {
      size = (await stat(this.ndjsonPath)).size;
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
      await writeFile(this.ndjsonPath, '');
      size = 0;
    }
    if (size > expected) {
      await truncate(this.ndjsonPath, expected);
      this.logger.warn({ previousBytes: size, checkpointBytes: expected }, 'truncated ndjson tail past checkpoint');
      size = expected;
    } else if (size < expected) {
      this.logger.warn({ fileBytes: size, checkpointBytes: expected }, 'ndjson is shorter than the checkpoint; later events append at the current end');
    }
    this.bytes = size;
    this.fh = await open(this.ndjsonPath, 'r+');
    if (this.sqliteEnabled) this.#openSqlite();
    return this.bytes;
  }

  #openSqlite() {
    this.db = new DatabaseSync(this.sqlitePath);
    this.db.exec('PRAGMA journal_mode = WAL;');
    this.db.exec('PRAGMA synchronous = FULL;');
    this.db.exec('PRAGMA busy_timeout = 5000;');
    this.db.exec(SCHEMA);
    this.insert = this.db.prepare(`
      INSERT OR IGNORE INTO approvals (
        chain_id, token, symbol, name, owner, spender, value,
        block_number, block_hash, transaction_hash, log_index, timestamp
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
  }

  async beginChunk() {
    if (this.inChunk) throw new Error('a chunk is already open');
    this.tmpPath = join(
      this.dataDir,
      `.partial-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}.ndjson`,
    );
    this.tmpFh = await open(this.tmpPath, 'w');
    this.tmpBytes = 0;
    if (this.db) {
      this.db.exec('BEGIN IMMEDIATE');
      this.txnOpen = true;
    }
    this.inChunk = true;
  }

  async writeEvent(event) {
    if (!this.inChunk) throw new Error('no chunk is open');
    const line = `${JSON.stringify(event)}\n`;
    const buf = Buffer.from(line);
    await writeFull(this.tmpFh, buf);
    this.tmpBytes += buf.length;
    if (this.insert) {
      this.insert.run(
        event.chainId,
        event.token,
        event.symbol ?? null,
        event.name ?? null,
        event.owner,
        event.spender,
        event.value,
        event.blockNumber,
        event.blockHash ?? null,
        event.transactionHash,
        event.logIndex,
        event.timestamp ?? null,
      );
    }
  }

  async commitChunk() {
    if (!this.inChunk) throw new Error('no chunk is open');
    await this.tmpFh.sync();
    await this.tmpFh.close();
    this.tmpFh = null;
    if (this.txnOpen) {
      this.db.exec('COMMIT');
      this.txnOpen = false;
    }
    try {
      if (this.tmpBytes > 0) await this.#appendTemp();
      await rm(this.tmpPath, { force: true });
      this.tmpPath = null;
      this.inChunk = false;
      return this.bytes;
    } catch (error) {
      await this.#rewindMain();
      throw error;
    }
  }

  async #appendTemp() {
    await this.fh.truncate(this.bytes);
    await this.fh.sync();
    const src = await open(this.tmpPath, 'r');
    try {
      const buf = Buffer.alloc(COPY_BUFFER);
      let srcPos = 0;
      let destPos = this.bytes;
      for (;;) {
        const { bytesRead } = await src.read(buf, 0, buf.length, srcPos);
        if (bytesRead === 0) break;
        await writeFullAt(this.fh, buf, destPos, bytesRead);
        srcPos += bytesRead;
        destPos += bytesRead;
      }
      if (destPos - this.bytes !== this.tmpBytes) {
        throw new Error('short copy while committing chunk');
      }
      await this.fh.sync();
      this.bytes = destPos;
    } finally {
      await src.close();
    }
  }

  async rewindTo(bytes) {
    if (!Number.isInteger(bytes) || bytes < 0) {
      throw new Error('rewind target must be a non-negative integer');
    }
    this.bytes = bytes;
    if (this.fh) await this.#rewindMain();
  }

  async abortChunk() {
    if (this.tmpFh) {
      await this.tmpFh.close().catch(() => {});
      this.tmpFh = null;
    }
    if (this.tmpPath) {
      await rm(this.tmpPath, { force: true });
      this.tmpPath = null;
    }
    if (this.txnOpen) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        // The connection may already have rolled the transaction back.
      }
      this.txnOpen = false;
    }
    if (this.fh) await this.#rewindMain();
    this.inChunk = false;
    this.tmpBytes = 0;
  }

  async #rewindMain() {
    await this.fh.truncate(this.bytes);
    await this.fh.sync();
  }

  async close() {
    await this.abortChunk();
    if (this.fh) {
      await this.fh.sync();
      await this.fh.close();
      this.fh = null;
    }
    if (this.db) {
      this.db.close();
      this.db = null;
      this.insert = null;
    }
  }
}
