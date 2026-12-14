import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { id, toBeHex, zeroPadValue } from 'ethers';
import { normalizeConfig } from '../src/config.js';
import { APPROVAL_TOPIC } from '../src/scan/decoder.js';

export async function tempDir() {
  return mkdtemp(join(tmpdir(), 'bsc-scan-'));
}

export async function removeDir(dir) {
  await rm(dir, { recursive: true, force: true });
}

export function fastClock() {
  let time = 1_000_000;
  const sleeps = [];
  return {
    sleeps,
    now: () => time,
    sleep: async (ms) => {
      sleeps.push(ms);
      time += ms;
    },
    random: () => 0,
  };
}

export function captureLogger() {
  const entries = [];
  const write = (level) => (obj, msg) => {
    if (typeof obj === 'string') entries.push({ level, msg: obj });
    else entries.push({ level, msg, ...(obj ?? {}) });
  };
  const logger = {
    info: write('info'),
    warn: write('warn'),
    error: write('error'),
    debug: write('debug'),
    child() {
      return logger;
    },
  };
  return {
    entries,
    logger,
    text() {
      return JSON.stringify(entries);
    },
  };
}

export function createMockFetch(handler) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push({ url, body, init });
    const outcome = await handler({ url, body, init, calls });
    if (outcome instanceof Response) return outcome;
    const status = outcome.status ?? 200;
    const headers = outcome.headers ?? { 'content-type': 'application/json' };
    let payload = outcome.payload;
    if (payload === undefined) {
      payload = outcome.error
        ? { jsonrpc: '2.0', id: body.id, error: outcome.error }
        : { jsonrpc: '2.0', id: body.id, result: outcome.result };
    }
    return new Response(JSON.stringify(payload), { status, headers });
  };
  return { fetchImpl, calls };
}

export function makeApprovalLog({
  token = '0x55d398326f99059fF775485246999027B3197955',
  owner = '0x1111111111111111111111111111111111111111',
  spender = '0x2222222222222222222222222222222222222222',
  value = 1000n,
  blockNumber = 100,
  logIndex = 0,
  transactionHash = '0xabc',
  removed = false,
}) {
  return {
    address: token,
    topics: [
      APPROVAL_TOPIC,
      zeroPadValue(owner, 32),
      zeroPadValue(spender, 32),
    ],
    data: toBeHex(BigInt(value), 32),
    blockNumber: toBeHex(blockNumber),
    logIndex: toBeHex(logIndex),
    transactionHash,
    blockHash: `0x${'ab'.repeat(32)}`,
    removed,
  };
}

export function topicMatchesApproval() {
  return id('Approval(address,address,uint256)');
}

export function testConfig(dir, overrides = {}) {
  const { mongo, ...rest } = overrides;
  return normalizeConfig({
    endpoints: ['https://rpc.test/a', 'https://rpc.test/b'],
    tokens: [{
      symbol: 'USDT',
      name: 'BSC-USD',
      address: '0x55d398326f99059fF775485246999027B3197955',
      decimals: 18,
    }],
    confirmations: 0,
    chunkSize: 25,
    minChunkSize: 5,
    maxRps: 1_000_000,
    globalMaxRps: 1_000_000,
    maxConcurrent: 2,
    maxAttempts: 4,
    backoffBaseMs: 500,
    backoffCapMs: 30_000,
    circuitFailureThreshold: 2,
    circuitCooldownMs: 1_000,
    rateLimitCooldownMs: 50,
    requestTimeoutMs: 2_000,
    pollIntervalMs: 0,
    fetchTimestamps: false,
    sqlite: false,
    ndjson: false,
    dataDir: dir,
    ...rest,
    mongo: {
      database: 'bsc_approvals',
      partition: 'monthly',
      batchSize: 500,
      flushMs: 60_000,
      ...mongo,
    },
  });
}

export function recordingMongo(initial = {}) {
  const events = [];
  const flushes = [];
  const state = {
    lastCompletedBlock: initial.lastCompletedBlock ?? null,
    chunkSize: initial.chunkSize ?? null,
  };
  return {
    events,
    flushes,
    state,
    async open() {},
    async writeEvent(event, token) {
      events.push({ event, symbol: token.symbol });
    },
    async flush() {
      flushes.push(events.length);
    },
    async loadState() {
      if (state.lastCompletedBlock == null) return null;
      return { lastCompletedBlock: state.lastCompletedBlock, chunkSize: state.chunkSize };
    },
    async saveState(next) {
      state.lastCompletedBlock = next.lastCompletedBlock;
      state.chunkSize = next.chunkSize;
    },
    async clearState() {
      state.lastCompletedBlock = null;
      state.chunkSize = null;
    },
    async maxObservedBlock() {
      return initial.maxObservedBlock ?? null;
    },
    async close() {},
  };
}
