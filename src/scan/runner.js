import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { assertRunnable } from '../config.js';
import { fromHex, toHex } from '../hex.js';
import { Metrics } from '../metrics.js';
import { atomicWriteFile } from '../persist/atomic.js';
import { loadCheckpoint, saveCheckpoint } from '../persist/checkpoint.js';
import { OutputJournal } from '../persist/journal.js';
import { MongoEventSink } from '../persist/mongo.js';
import { RpcClient } from '../rpc/client.js';
import { computeBackoffMs, EndpointRotator } from '../rpc/rotator.js';
import { ScanAbort, isFatalFsError, isScanAbort, noopLogger, sleep as defaultSleep } from '../util.js';
import {
  clampChunk,
  confirmedHead,
  nextChunk,
  noteChunkResult,
  shrinkChunkSize,
} from './chunkPlanner.js';
import { APPROVAL_TOPIC, decodeApprovalLog } from './decoder.js';
import { resumeCursor } from './resume.js';
import {
  assignBlockTimestamps,
  estimateCredits,
  refineAnchors,
} from './timestamps.js';

export async function runScan(opts) {
  const config = opts.config;
  const logger = opts.logger ?? noopLogger;
  const signal = opts.signal;
  const sleepFn = opts.sleep ?? defaultSleep;
  const metrics = new Metrics();
  const progress = opts.progress ?? Boolean(process.stderr.isTTY);
  assertRunnable(config);

  await mkdir(config.dataDir, { recursive: true });
  const checkpointPath = join(config.dataDir, 'checkpoint.json');
  const checkpoint = await loadCheckpoint(checkpointPath, config.chainId);
  if (checkpoint.updatedAt != null && checkpoint.chainId !== config.chainId) {
    throw new Error(`Checkpoint chain id is ${checkpoint.chainId}; configuration expects chain id ${config.chainId}`);
  }
  checkpoint.chainId = config.chainId;
  if (!opts.mongoSink && !config.mongo?.uri) {
    throw new Error('MONGODB_URI is required. See .env.example.');
  }

  const journal = opts.journal !== undefined
    ? opts.journal
    : (config.ndjson || config.sqlite)
      ? new OutputJournal({
        dataDir: config.dataDir,
        sqlite: config.sqlite,
        logger,
      })
      : null;
  const mongo = opts.mongoSink ?? new MongoEventSink({
    uri: config.mongo.uri,
    database: config.mongo.database,
    partition: config.mongo.partition,
    collectionPattern: config.mongo.collectionPattern,
    batchSize: config.mongo.batchSize,
    flushMs: config.mongo.flushMs,
    now: opts.now,
    logger,
  });
  let rotator;
  let stopped = false;

  try {
    if (journal) {
      const fileBytes = await journal.open(checkpoint.ndjsonBytes);
      if (fileBytes !== checkpoint.ndjsonBytes) {
        logger.warn({
          fileBytes,
          checkpointBytes: checkpoint.ndjsonBytes,
        }, 'reconciled ndjson length with the checkpoint');
        checkpoint.ndjsonBytes = fileBytes;
        checkpoint.updatedAt = new Date().toISOString();
        await saveCheckpoint(checkpointPath, checkpoint);
      }
    }
    await mongo.open();
    const resume = await selectResume(mongo, config, opts);
    logger.info({
      resumeFrom: resume.cursor + 1,
      source: resume.source,
      startBlock: resume.startBlock,
    }, 'resume point selected');

    rotator = new EndpointRotator({
      urls: config.endpoints,
      maxRps: config.maxRps,
      globalMaxRps: config.globalMaxRps,
      maxConcurrent: config.maxConcurrent,
      maxAttempts: config.maxAttempts,
      backoffBaseMs: config.backoffBaseMs,
      backoffCapMs: config.backoffCapMs,
      circuitFailureThreshold: config.circuitFailureThreshold,
      circuitCooldownMs: config.circuitCooldownMs,
      rateLimitCooldownMs: config.rateLimitCooldownMs,
      quotaCooldownMs: config.quotaCooldownMs,
      now: opts.now,
      sleep: sleepFn,
      random: opts.random,
      signal,
      logger,
    });
    const client = new RpcClient({
      rotator,
      fetchImpl: opts.fetchImpl,
      timeoutMs: config.requestTimeoutMs,
      maxBodyBytes: config.maxBodyBytes,
      logger,
      signal,
    });

    const reportedChainId = fromHex(await client.getChainId());
    if (reportedChainId !== config.chainId) {
      throw new Error(`Connected RPC reports chain id ${reportedChainId}; configuration expects chain id ${config.chainId}`);
    }

    logger.info({
      mode: opts.mode,
      chainId: reportedChainId,
      tokens: config.tokens.map((token) => token.symbol),
      endpoints: rotator.stats().map((endpoint) => endpoint.label),
      chunkSize: config.chunkSize,
      confirmations: config.confirmations,
      sqlite: config.sqlite,
      timestampMode: config.timestampMode,
      logFilterMode: config.logFilterMode,
      mongoDatabase: config.mongo?.database ?? null,
      mongoPartition: config.mongo?.partition ?? null,
      mongoBatchSize: config.mongo?.batchSize ?? null,
      ...estimateCredits({
        timestampMode: config.timestampMode,
        chunkSize: config.chunkSize,
        pollIntervalMs: config.pollIntervalMs,
      }),
    }, 'infura credit estimate');

    const ctx = {
      config,
      logger,
      signal,
      sleepFn,
      metrics,
      progress,
      checkpoint,
      checkpointPath,
      journal,
      mongo,
      client,
      rotator,
      opts,
      chunksThisRun: 0,
      cursor: resume.cursor,
      chunkSize: clampChunk(
        resume.chunkSize ?? config.chunkSize,
        config.minChunkSize,
        config.chunkSize,
      ),
      smallStreak: 0,
      timestampAnchor: null,
      timestampRate: null,
      tokensByAddress: new Map(config.tokens.map((token) => [token.address.toLowerCase(), token])),
    };

    if (opts.mode === 'follow') {
      if (opts.toBlock != null) logger.warn('follow mode stays at the confirmed head and ignores the end block');
      stopped = await follow(ctx);
    } else if (opts.mode === 'scan') {
      stopped = await scanOnce(ctx);
    } else {
      throw new Error(`Unknown mode "${opts.mode}". Use scan or follow.`);
    }

    return metrics.snapshot(rotator, {
      mode: opts.mode,
      ndjsonBytes: checkpoint.ndjsonBytes,
      stoppedEarly: stopped,
    });
  } finally {
    try {
      await mongo.close();
    } catch (error) {
      logger.warn({ err: error.message }, 'mongo close failed');
    }
    try {
      await journal?.close();
    } catch (error) {
      logger.warn({ err: error.message }, 'journal close failed');
    }
    if (rotator) await persistMetrics(config, metrics, rotator, logger, opts.mode);
    if (progress) process.stderr.write('\n');
  }
}

async function scanOnce(ctx) {
  const endBlock = await resolveEndBlock(ctx);
  ctx.logger.info({ endBlock }, 'historical range selected');
  return scanForward(ctx, endBlock);
}

async function follow(ctx) {
  let polls = 0;
  let knownSafeHead = null;
  for (;;) {
    if (ctx.signal?.aborted) throw new ScanAbort();
    const behind = knownSafeHead != null && (knownSafeHead - ctx.cursor) > ctx.chunkSize;
    if (!behind) {
      const tip = fromHex(await ctx.client.getBlockNumber());
      knownSafeHead = confirmedHead(tip, ctx.config.confirmations);
      polls += 1;
      ctx.logger.info({ tip, safeHead: knownSafeHead, poll: polls }, 'polled head');
    } else {
      ctx.logger.info({
        safeHead: knownSafeHead,
        cursor: ctx.cursor,
        chunkSize: ctx.chunkSize,
      }, 'more than one chunk behind; scanning toward the last known head');
    }
    const stopped = await scanForward(ctx, knownSafeHead);
    if (stopped) return true;
    if (ctx.cursor >= knownSafeHead) {
      if (ctx.opts.stopAfterPolls != null && polls >= ctx.opts.stopAfterPolls) return false;
      await ctx.sleepFn(ctx.config.pollIntervalMs, ctx.signal);
    }
  }
}

async function resolveEndBlock(ctx) {
  const tip = fromHex(await ctx.client.getBlockNumber());
  const safeHead = confirmedHead(tip, ctx.config.confirmations);
  if (ctx.opts.toBlock == null) {
    ctx.logger.info({ tip, safeHead }, 'scan will stop at the confirmed head');
    return safeHead;
  }
  if (ctx.opts.toBlock > safeHead) {
    ctx.logger.warn({
      requestedEnd: ctx.opts.toBlock,
      safeHead,
      tip,
    }, 'end block is past the confirmed head; capping the scan there');
    return safeHead;
  }
  return ctx.opts.toBlock;
}

async function scanForward(ctx, endBlock) {
  if (ctx.cursor >= endBlock) {
    if (ctx.cursor > endBlock) {
      ctx.logger.warn({
        lastCompletedBlock: ctx.cursor,
        endBlock,
      }, 'confirmed head is behind the checkpoint; leaving saved progress in place');
    } else {
      ctx.logger.info({ lastCompletedBlock: ctx.cursor, endBlock }, 'range is already covered');
    }
    return false;
  }

  let { chunkSize } = ctx;
  let { smallStreak } = ctx;
  let chunkRetries = 0;
  const maxChunkRetries = ctx.opts.maxChunkRetries ?? Number.POSITIVE_INFINITY;
  ctx.logger.info({
    fromBlock: ctx.cursor + 1,
    endBlock,
    chunkSize,
    tokens: ctx.config.tokens.map((token) => token.symbol),
  }, 'scanning block range');

  while (ctx.cursor < endBlock) {
    if (ctx.signal?.aborted) throw new ScanAbort();
    const range = nextChunk(ctx.cursor, endBlock, chunkSize);
    let committed = false;
    try {
      const persisted = await fetchAndPersist(ctx, range);
      const previousBytes = ctx.checkpoint.ndjsonBytes;
      const previousCursor = ctx.cursor;
      ctx.cursor = range.toBlock;
      const adapted = noteChunkResult(
        { chunkSize, smallStreak },
        persisted.logCount,
        {
          minChunkSize: ctx.config.minChunkSize,
          maxChunkSize: ctx.config.chunkSize,
          proactiveShrinkAt: ctx.config.proactiveShrinkAt,
          growBelow: ctx.config.growBelow,
        },
      );
      chunkSize = adapted.chunkSize;
      smallStreak = adapted.smallStreak;
      ctx.chunkSize = chunkSize;
      ctx.smallStreak = smallStreak;
      ctx.checkpoint.lastCompletedBlock = ctx.cursor;
      ctx.checkpoint.chunkSize = chunkSize;
      ctx.checkpoint.ndjsonBytes = persisted.ndjsonBytes;
      ctx.checkpoint.updatedAt = new Date().toISOString();
      try {
        await ctx.mongo.saveState({
          chainId: ctx.config.chainId,
          lastCompletedBlock: ctx.cursor,
          chunkSize,
        });
        await saveCheckpoint(ctx.checkpointPath, ctx.checkpoint);
      } catch (error) {
        ctx.cursor = previousCursor;
        ctx.checkpoint.lastCompletedBlock = previousCursor < 0 ? null : previousCursor;
        ctx.checkpoint.ndjsonBytes = previousBytes;
        if (typeof ctx.journal?.rewindTo === 'function') await ctx.journal.rewindTo(previousBytes);
        throw error;
      }
      committed = true;
      chunkRetries = 0;
      ctx.chunksThisRun += 1;
      await persistMetrics(ctx.config, ctx.metrics, ctx.rotator, ctx.logger, ctx.opts.mode);
      if (ctx.metrics.chunks % 10 === 0) {
        ctx.logger.info(ctx.metrics.snapshot(ctx.rotator), 'progress');
      }
      if (ctx.opts.stopAfterChunks != null && ctx.chunksThisRun >= ctx.opts.stopAfterChunks) return true;
      if (ctx.signal?.aborted) throw new ScanAbort();
    } catch (error) {
      if (!committed && ctx.journal) await ctx.journal.abortChunk();
      if (isScanAbort(error) || ctx.signal?.aborted) throw new ScanAbort();
      if (isFatalFsError(error)) throw error;
      const classification = error.classification ?? {};
      if (classification.retryable !== true && classification.shrink !== true && classification.suggestShrink !== true) {
        throw error;
      }
      const shrinkNow = classification.shrink === true
        || (classification.suggestShrink === true && chunkRetries >= 1);
      if (shrinkNow) {
        const nextSize = shrinkChunkSize(chunkSize, ctx.config.minChunkSize);
        if (nextSize === chunkSize) {
          if (classification.shrink === true) {
            throw new Error(`Block range ${range.fromBlock}-${range.toBlock} is still too large at min chunk size ${chunkSize}`);
          }
        } else {
          ctx.logger.warn({
            fromBlock: range.fromBlock,
            toBlock: range.toBlock,
            chunkSize,
            nextSize,
            reason: classification.reason,
          }, 'shrinking chunk');
          chunkSize = nextSize;
          ctx.chunkSize = chunkSize;
          smallStreak = 0;
          ctx.smallStreak = 0;
          chunkRetries = 0;
          ctx.metrics.shrinks += 1;
          continue;
        }
      }
      chunkRetries += 1;
      ctx.metrics.errors += 1;
      if (chunkRetries > maxChunkRetries) throw error;
      const delay = computeBackoffMs(
        chunkRetries,
        ctx.config.backoffBaseMs,
        ctx.config.backoffCapMs,
        ctx.opts.random ?? Math.random,
      );
      ctx.logger.warn({
        fromBlock: range.fromBlock,
        toBlock: range.toBlock,
        delayMs: delay,
        attempt: chunkRetries,
        reason: classification.reason ?? 'error',
        err: error.message,
      }, 'chunk failed; retrying');
      await ctx.sleepFn(delay, ctx.signal);
    }
  }
  return false;
}

async function selectResume(mongo, config, opts) {
  const startBlock = opts.fromBlock ?? config.startBlock;
  if (opts.resetCursor) {
    await mongo.clearState();
    return {
      cursor: resumeCursor({ startBlock }),
      chunkSize: null,
      source: 'startBlock',
      startBlock,
    };
  }
  const remote = await mongo.loadState();
  if (remote?.lastCompletedBlock != null) {
    return {
      cursor: resumeCursor({ checkpointBlock: remote.lastCompletedBlock, startBlock }),
      chunkSize: remote.chunkSize,
      source: 'scanner_state',
      startBlock,
    };
  }
  const observed = await mongo.maxObservedBlock(config.tokens);
  if (observed != null) {
    return {
      cursor: resumeCursor({ maxObservedBlock: observed, startBlock }),
      chunkSize: null,
      source: 'maxBlockNumber',
      startBlock,
    };
  }
  return {
    cursor: resumeCursor({ startBlock }),
    chunkSize: null,
    source: 'startBlock',
    startBlock,
  };
}

async function fetchAndPersist(ctx, range) {
  const addresses = ctx.config.tokens.map((token) => token.address);
  let response;
  try {
    response = await ctx.client.getLogs({
      address: ctx.config.logFilterMode === 'topic_only' ? null : addresses,
      fromBlock: range.fromBlock,
      toBlock: range.toBlock,
      topics: [APPROVAL_TOPIC],
    });
  } catch (error) {
    if (isScanAbort(error)) throw new ScanAbort();
    throw error;
  }

  const logs = Array.isArray(response.result) ? response.result : null;
  if (!logs) {
    throw Object.assign(new Error('eth_getLogs result was not an array'), {
      classification: { retryable: true, shrink: false, suggestShrink: false, reason: 'upstream' },
    });
  }

  const stamps = await stampChunk(ctx, range, logs);
  if (ctx.journal) await ctx.journal.beginChunk();
  let eventCount = 0;
  try {
    for (const log of logs) {
      const token = ctx.tokensByAddress.get(String(log.address ?? '').toLowerCase());
      if (!token) {
        ctx.metrics.skipped += 1;
        continue;
      }
      const decoded = decodeApprovalLog(log, {
        chainId: ctx.config.chainId,
        address: token.address,
        symbol: token.symbol,
        name: token.name,
      });
      if (!decoded) {
        ctx.metrics.skipped += 1;
        continue;
      }
      const stamp = stamps.get(decoded.blockNumber);
      decoded.timestamp = stamp?.timestamp ?? null;
      decoded.timestampSource = stamp?.timestampSource ?? null;
      await ctx.mongo.writeEvent(decoded, token);
      if (ctx.journal) await ctx.journal.writeEvent(decoded);
      eventCount += 1;
    }
    await ctx.mongo.flush();
    const ndjsonBytes = ctx.journal ? await ctx.journal.commitChunk() : ctx.checkpoint.ndjsonBytes;
    ctx.metrics.events += eventCount;
    ctx.metrics.chunks += 1;
    ctx.logger.info({
      endpoint: response.endpointLabel,
      fromBlock: range.fromBlock,
      toBlock: range.toBlock,
      events: eventCount,
      totalEvents: ctx.metrics.events,
      tokens: addresses.length,
      logFilterMode: ctx.config.logFilterMode,
      latencyMs: response.latencyMs,
    }, 'chunk committed');
    if (ctx.progress) {
      process.stderr.write(`\r${range.fromBlock}-${range.toBlock} events=${eventCount} total=${ctx.metrics.events} via ${response.endpointLabel}   `);
    }
    return {
      ndjsonBytes,
      eventCount,
      logCount: logs.length,
    };
  } catch (error) {
    if (ctx.journal) await ctx.journal.abortChunk();
    throw error;
  }
}

async function stampChunk(ctx, range, logs) {
  const mode = ctx.config.timestampMode;
  const blocks = uniqueBlocks(logs);
  if (mode === 'none' || blocks.length === 0) return new Map();
  if (mode === 'exact') return loadExactTimestamps(ctx, blocks);
  try {
    const resolved = await refineAnchors({
      fromBlock: range.fromBlock,
      toBlock: range.toBlock,
      cached: ctx.timestampAnchor,
      spacing: ctx.config.timestampAnchorSpacing,
      previousRate: ctx.timestampRate,
      fetchTimes: (requested) => fetchAnchorTimes(ctx, requested),
    });
    if (resolved.failed || resolved.anchors.length === 0) {
      ctx.logger.warn({
        fromBlock: range.fromBlock,
        toBlock: range.toBlock,
      }, 'anchor timestamp fetch failed; events in this chunk are undated and can be backfilled later');
      return new Map();
    }
    const right = resolved.anchors.at(-1);
    ctx.timestampAnchor = right ? { block: right.block, time: right.time } : ctx.timestampAnchor;
    ctx.timestampRate = resolved.previousRate;
    if (right) ctx.highestSeenBlock = Math.max(ctx.highestSeenBlock ?? 0, right.block);
    return assignBlockTimestamps(blocks, resolved.anchors);
  } catch (error) {
    if (isScanAbort(error)) throw error;
    ctx.logger.warn({
      err: error.message,
      fromBlock: range.fromBlock,
      toBlock: range.toBlock,
    }, 'anchor timestamp fetch failed; events in this chunk are undated and can be backfilled later');
    return new Map();
  }
}

function uniqueBlocks(logs) {
  const seen = new Set();
  const blocks = [];
  for (const log of logs) {
    if (!log || log.removed === true || log.blockNumber == null) continue;
    let blockNumber;
    try {
      blockNumber = fromHex(log.blockNumber);
    } catch {
      continue;
    }
    if (seen.has(blockNumber)) continue;
    seen.add(blockNumber);
    blocks.push(blockNumber);
  }
  return blocks;
}

async function fetchAnchorTimes(ctx, blocks) {
  if (ctx.signal?.aborted) throw new ScanAbort();
  const response = await ctx.client.batch(blocks.map((blockNumber) => ({
    method: 'eth_getBlockByNumber',
    params: [toHex(blockNumber), false],
  })));
  const rows = Array.isArray(response.batch) ? response.batch : [];
  const out = [];
  for (const row of rows) {
    if (row?.result?.number == null || row.result.timestamp == null) continue;
    const block = fromHex(row.result.number);
    ctx.highestSeenBlock = Math.max(ctx.highestSeenBlock ?? 0, block);
    out.push({ block, time: fromHex(row.result.timestamp) });
  }
  return out;
}

async function loadExactTimestamps(ctx, blocks) {
  const timestamps = new Map();
  for (let index = 0; index < blocks.length; index += ctx.config.timestampBatchSize) {
    const slice = blocks.slice(index, index + ctx.config.timestampBatchSize);
    try {
      const fetched = await fetchAnchorTimes(ctx, slice);
      for (const anchor of fetched) {
        timestamps.set(anchor.block, { timestamp: anchor.time, timestampSource: 'exact' });
      }
    } catch (error) {
      if (isScanAbort(error)) throw error;
      ctx.logger.warn({
        err: error.message,
        blocks: slice.length,
      }, 'exact timestamp batch failed; those events keep a null timestamp');
    }
  }
  return timestamps;
}

async function persistMetrics(config, metrics, rotator, logger, mode) {
  try {
    const body = `${JSON.stringify(metrics.snapshot(rotator, { mode }), null, 2)}\n`;
    await atomicWriteFile(join(config.dataDir, 'metrics.json'), body);
  } catch (error) {
    logger.warn({ err: error.message }, 'metrics file was not updated');
  }
}
