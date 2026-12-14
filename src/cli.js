import { pathToFileURL } from 'node:url';
import { resolve } from 'node:path';
import { loadConfig, parseBlock } from './config.js';
import { createLogger } from './logger.js';
import { resetScanData } from './persist/checkpoint.js';
import { runScan } from './scan/runner.js';
import { isScanAbort } from './util.js';

const HELP = `bsc-approval-scanner

Stream ERC-20 Approval events from BNB Smart Chain into NDJSON (and SQLite).

Usage:
  npm start
  npm run follow
  npm run scan -- --from <block> [--to <block|latest>]
  npm test

Options:
  --from <block>         Start block when Mongo has no cursor and no events
  --to <block|latest>    Inclusive end block for scan (default: confirmed head)
  --config <path>        Token and tuning file (default: config.json)
  --chunk-size <n>       Override the eth_getLogs block window
  --confirmations <n>    Blocks to stay behind the chain tip
  --reset                Delete local data and restart the Mongo cursor at the start block
  --pretty               Human-readable logs
  --json                 JSON logs
  --help                 Show this help

Environment (see .env.example):
  INFURA_BSC_URLS, INFURA_PROJECT_IDS, MONGODB_URI, START_BLOCK, END_BLOCK,
  CONFIRMATIONS, CHUNK_SIZE, MAX_RPS, MAX_CONCURRENT, NDJSON, SQLITE, DATA_DIR

MongoDB is the primary store. npm start resumes from scanner_state, or from
the highest stored blockNumber, or from START_BLOCK (default 149268). One
eth_getLogs call per chunk covers every configured token. Monthly collections
look like USDT_2026_12. Set MONGODB_PARTITION=none for USDT, USDC, WBNB, BTCB, DAI.
`;

export function parseArgs(argv) {
  const args = { _: [] };
  const flags = new Set(['reset', 'pretty', 'json', 'help']);
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (!token.startsWith('--')) {
      args._.push(token);
      continue;
    }
    const key = token.slice(2);
    if (flags.has(key)) {
      args[key] = true;
      continue;
    }
    const value = argv[i + 1];
    if (value == null || value.startsWith('--')) {
      throw new Error(`Missing value for --${key}`);
    }
    args[key] = value;
    i += 1;
  }
  return args;
}

export function bindShutdown(controller, logger, emitter = process) {
  const onSignal = (signal) => {
    logger.info({ signal }, 'shutdown requested; a chunk already fetched will be committed, then the process will exit');
    controller.abort();
  };
  const onInt = () => onSignal('SIGINT');
  const onTerm = () => onSignal('SIGTERM');
  emitter.once('SIGINT', onInt);
  emitter.once('SIGTERM', onTerm);
  return () => {
    emitter.removeListener('SIGINT', onInt);
    emitter.removeListener('SIGTERM', onTerm);
  };
}

export async function main(argv = process.argv.slice(2), env = process.env) {
  const cli = parseArgs(argv);
  if (cli.help || cli._[0] === 'help') {
    process.stdout.write(`${HELP}\n`);
    return;
  }
  if (!cli._[0]) {
    process.stdout.write(`${HELP}\n`);
    process.exitCode = 1;
    return;
  }
  const pretty = cli.json ? false : cli.pretty === true ? true : parseOptionalBool(env.LOG_PRETTY);
  const logger = createLogger({ level: env.LOG_LEVEL || 'info', pretty });
  try {
    if (cli._[0] !== 'scan' && cli._[0] !== 'follow') {
      throw new Error(`Unknown command "${cli._[0]}". Use scan or follow.`);
    }
    const { config, warnings } = await loadConfig({ cwd: process.cwd(), env, cli });
    for (const warning of warnings) logger.warn(warning);
    const explicitStart = cli.from ?? (env.START_BLOCK != null && env.START_BLOCK !== '' ? env.START_BLOCK : null);
    const fromBlock = explicitStart == null ? null : parseBlock(explicitStart, '--from');
    const toBlock = parseBlock(cli.to ?? env.END_BLOCK, '--to');
    if (cli.reset) {
      await resetScanData(config.dataDir, process.cwd());
      logger.warn({ dataDir: config.dataDir, startBlock: fromBlock ?? config.startBlock }, 'deleted local scan data; the Mongo cursor restarts at the start block');
    }
    const controller = new AbortController();
    const unbind = bindShutdown(controller, logger);
    try {
      const result = await runScan({
        mode: cli._[0],
        config,
        logger,
        signal: controller.signal,
        fromBlock,
        toBlock,
        resetCursor: Boolean(cli.reset),
        progress: Boolean(process.stderr.isTTY),
      });
      logger.info({
        events: result.events,
        chunks: result.chunks,
        ndjsonBytes: result.ndjsonBytes,
        mode: result.mode,
      }, 'scan finished');
    } catch (error) {
      if (isScanAbort(error)) {
        logger.info('scan stopped');
        return;
      }
      throw error;
    } finally {
      unbind();
    }
  } catch (error) {
    logger.error({ err: error.message }, 'scan failed');
    process.exitCode = 1;
  }
}

function parseOptionalBool(value) {
  if (value == null || value === '') return undefined;
  const text = String(value).toLowerCase();
  if (['1', 'true', 'yes', 'on'].includes(text)) return true;
  if (['0', 'false', 'no', 'off'].includes(text)) return false;
  return undefined;
}

function invokedDirectly() {
  const entry = process.argv[1];
  if (!entry) return false;
  return import.meta.url === pathToFileURL(resolve(entry)).href;
}

if (invokedDirectly()) {
  main().catch((error) => {
    process.stderr.write(`${error?.message ?? error}\n`);
    process.exitCode = 1;
  });
}
