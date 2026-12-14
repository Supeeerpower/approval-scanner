import { readFile } from 'node:fs/promises';
import { isAbsolute, resolve } from 'node:path';
import { getAddress } from 'ethers';
import { defaultCollectionPattern, withAuthSource } from './persist/mongoPartitions.js';

export const DEFAULTS = {
  chainId: 56,
  confirmations: 15,
  chunkSize: 2000,
  minChunkSize: 10,
  maxRps: 4,
  globalMaxRps: null,
  maxConcurrent: 2,
  maxAttempts: 5,
  backoffBaseMs: 500,
  backoffCapMs: 30_000,
  circuitFailureThreshold: 3,
  circuitCooldownMs: 30_000,
  rateLimitCooldownMs: 2_000,
  quotaCooldownMs: null,
  requestTimeoutMs: 20_000,
  pollIntervalMs: 12_000,
  fetchTimestamps: true,
  timestampBatchSize: 20,
  timestampAnchorSpacing: 2_000,
  timestampMode: 'interpolate',
  maxBufferedEvents: 2_000,
  proactiveShrinkAt: 8_000,
  growBelow: 500,
  sqlite: false,
  ndjson: false,
  dataDir: 'data',
  logLevel: 'info',
  maxBodyBytes: 32 * 1024 * 1024,
  startBlock: 149268,
  logFilterMode: 'address_list',
};

const INT_FIELDS = [
  ['chainId', 'CHAIN_ID', 1],
  ['confirmations', 'CONFIRMATIONS', 0],
  ['chunkSize', 'CHUNK_SIZE', 1],
  ['minChunkSize', 'MIN_CHUNK_SIZE', 1],
  ['maxConcurrent', 'MAX_CONCURRENT', 1],
  ['maxAttempts', 'MAX_ATTEMPTS', 1],
  ['backoffBaseMs', 'BACKOFF_BASE_MS', 1],
  ['backoffCapMs', 'BACKOFF_CAP_MS', 1],
  ['circuitFailureThreshold', 'CIRCUIT_FAILURE_THRESHOLD', 1],
  ['circuitCooldownMs', 'CIRCUIT_COOLDOWN_MS', 0],
  ['rateLimitCooldownMs', 'RATE_LIMIT_COOLDOWN_MS', 0],
  ['requestTimeoutMs', 'REQUEST_TIMEOUT_MS', 1],
  ['pollIntervalMs', 'POLL_INTERVAL_MS', 0],
  ['timestampBatchSize', 'TIMESTAMP_BATCH_SIZE', 1],
  ['timestampAnchorSpacing', 'TIMESTAMP_ANCHOR_SPACING', 1],
  ['maxBufferedEvents', 'MAX_BUFFERED_EVENTS', 1],
  ['proactiveShrinkAt', 'PROACTIVE_SHRINK_AT', 1],
  ['growBelow', 'GROW_BELOW', 0],
  ['maxBodyBytes', 'MAX_BODY_BYTES', 1],
  ['startBlock', 'START_BLOCK', 0],
];

const LOG_LEVELS = new Set(['trace', 'debug', 'info', 'warn', 'error', 'fatal', 'silent']);

export function parseBlock(value, name) {
  if (value == null || value === '' || value === 'latest') return null;
  const n = parseInteger(value, name);
  if (n < 0) throw new Error(`${name} must be a non-negative integer or latest`);
  return n;
}

export function splitCsv(value) {
  return String(value)
    .split(',')
    .map((part) => part.trim().replace(/^['"]|['"]$/g, ''))
    .filter(Boolean);
}

export async function loadConfig({ cwd = process.cwd(), env = process.env, cli = {} } = {}) {
  const configPath = resolve(cwd, cli.config ?? env.CONFIG_PATH ?? 'config.json');
  let file;
  try {
    file = JSON.parse(await readFile(configPath, 'utf8'));
  } catch (error) {
    if (error.code === 'ENOENT') throw new Error(`Config file not found at ${configPath}`);
    throw new Error(`Cannot read ${configPath}: ${error.message}`);
  }
  if (file == null || typeof file !== 'object' || Array.isArray(file)) {
    throw new Error(`Config file ${configPath} must be a JSON object`);
  }

  const warnings = [];
  for (const key of ['endpoints', 'infuraBscUrls', 'rpcUrls', 'projectIds', 'infuraProjectIds']) {
    if (file[key] != null) {
      warnings.push(`Ignoring ${key} in ${configPath}. Set INFURA_BSC_URLS or INFURA_PROJECT_IDS in the environment so project ids stay out of the repo.`);
    }
  }
  for (const key of ['mongoUri', 'mongodbUri']) {
    if (file[key] != null) {
      warnings.push('Ignoring MongoDB credentials in the config file. Set MONGODB_URI in the environment.');
    }
  }
  const fileMongo = file.mongo && typeof file.mongo === 'object' ? file.mongo : {};
  if (fileMongo.uri || fileMongo.url) {
    warnings.push('Ignoring MongoDB credentials in the config file. Set MONGODB_URI in the environment.');
  }

  const tokens = env.TOKENS_JSON
    ? parseTokensJson(env.TOKENS_JSON)
    : file.tokens;
  const endpoints = collectEndpoints(env);
  const config = normalizeConfig({
    ...file,
    ...intsFromEnv(env),
    ...boolsFromEnv(env),
    ...cliOverrides(cli),
    tokens,
    endpoints,
    mongo: mongoSettings(fileMongo, env),
    ndjson: env.NDJSON ?? file.ndjson,
    logFilterMode: env.LOG_FILTER_MODE ?? file.logFilterMode,
    timestampMode: env.TIMESTAMP_MODE ?? file.timestampMode,
    quotaCooldownMs: env.QUOTA_COOLDOWN_MS != null && env.QUOTA_COOLDOWN_MS !== ''
      ? env.QUOTA_COOLDOWN_MS
      : file.quotaCooldownMs,
    dataDir: cli.dataDir ?? env.DATA_DIR ?? file.dataDir ?? DEFAULTS.dataDir,
    logLevel: env.LOG_LEVEL ?? file.logLevel ?? DEFAULTS.logLevel,
  }, { cwd, configPath });

  return { config, warnings, configPath };
}

export function normalizeConfig(input, { cwd = process.cwd() } = {}) {
  const source = input ?? {};
  const config = { ...DEFAULTS };

  for (const [key, , min] of INT_FIELDS) {
    if (source[key] != null && source[key] !== '') {
      config[key] = parseInteger(source[key], key);
      if (config[key] < min) throw new Error(`${key} must be >= ${min}`);
    }
  }
  if (source.maxRps != null && source.maxRps !== '') {
    const maxRps = Number(source.maxRps);
    if (!(maxRps > 0) || Number.isNaN(maxRps)) throw new Error('maxRps must be greater than 0');
    config.maxRps = maxRps;
  }
  if (source.globalMaxRps != null && source.globalMaxRps !== '') {
    const globalMaxRps = Number(source.globalMaxRps);
    if (!(globalMaxRps > 0) || Number.isNaN(globalMaxRps)) {
      throw new Error('globalMaxRps must be greater than 0');
    }
    config.globalMaxRps = globalMaxRps;
  } else {
    config.globalMaxRps = null;
  }
  if (source.fetchTimestamps != null && source.fetchTimestamps !== '') {
    config.fetchTimestamps = parseBool(source.fetchTimestamps, 'fetchTimestamps');
  }
  if (source.sqlite != null && source.sqlite !== '') {
    config.sqlite = parseBool(source.sqlite, 'sqlite');
  }
  if (source.ndjson != null && source.ndjson !== '') {
    config.ndjson = parseBool(source.ndjson, 'ndjson');
  }
  config.mongo = normalizeMongo(source.mongo);
  config.logFilterMode = normalizeLogFilterMode(source.logFilterMode);
  config.timestampMode = normalizeTimestampMode(source);
  config.quotaCooldownMs = readOptionalNonNegative(source.quotaCooldownMs, 'quotaCooldownMs');
  if (source.logLevel != null && source.logLevel !== '') {
    config.logLevel = String(source.logLevel).toLowerCase();
  }
  if (!LOG_LEVELS.has(config.logLevel)) {
    throw new Error(`logLevel must be one of ${[...LOG_LEVELS].join(', ')}`);
  }
  if (config.minChunkSize > config.chunkSize) {
    throw new Error('minChunkSize cannot exceed chunkSize');
  }
  if (config.backoffCapMs < config.backoffBaseMs) {
    throw new Error('backoffCapMs cannot be lower than backoffBaseMs');
  }

  config.tokens = normalizeTokens(source.tokens ?? []);
  config.endpoints = normalizeEndpoints(source.endpoints ?? []);
  const endpointCount = Math.max(1, config.endpoints.length);
  if (config.globalMaxRps == null) config.globalMaxRps = config.maxRps * endpointCount;

  const dataDir = source.dataDir ?? DEFAULTS.dataDir;
  config.dataDir = isAbsolute(String(dataDir)) ? resolve(String(dataDir)) : resolve(cwd, String(dataDir));
  return config;
}

export function assertRunnable(config) {
  if (config.chainId !== 56) {
    throw new Error(`This scanner reads BNB Smart Chain (chain id 56); configuration says ${config.chainId}`);
  }
  if (!config.endpoints?.length) {
    throw new Error('No RPC endpoints configured. Set INFURA_BSC_URLS or INFURA_PROJECT_IDS. See .env.example.');
  }
  if (!config.tokens?.length) {
    throw new Error('No tokens are enabled. Add at least one token in config.json.');
  }
}

function intsFromEnv(env) {
  const out = {};
  for (const [key, envKey] of INT_FIELDS) {
    if (env[envKey] != null && env[envKey] !== '') out[key] = env[envKey];
  }
  if (env.MAX_RPS != null && env.MAX_RPS !== '') out.maxRps = env.MAX_RPS;
  if (env.GLOBAL_MAX_RPS != null && env.GLOBAL_MAX_RPS !== '') out.globalMaxRps = env.GLOBAL_MAX_RPS;
  return out;
}

function boolsFromEnv(env) {
  const out = {};
  if (env.FETCH_TIMESTAMPS != null && env.FETCH_TIMESTAMPS !== '') out.fetchTimestamps = env.FETCH_TIMESTAMPS;
  if (env.SQLITE != null && env.SQLITE !== '') out.sqlite = env.SQLITE;
  if (env.NDJSON != null && env.NDJSON !== '') out.ndjson = env.NDJSON;
  return out;
}

function readOptionalNonNegative(value, name) {
  if (value == null || value === '') return null;
  const parsed = parseInteger(value, name);
  if (parsed < 0) throw new Error(`${name} must be >= 0`);
  return parsed;
}

function normalizeTimestampMode(source) {
  let mode = String(source.timestampMode ?? 'interpolate').trim().toLowerCase();
  if (!['interpolate', 'exact', 'none'].includes(mode)) {
    throw new Error('TIMESTAMP_MODE must be interpolate, exact, or none');
  }
  if (source.fetchTimestamps === false) mode = 'none';
  return mode;
}

function normalizeLogFilterMode(value) {
  const mode = String(value ?? 'address_list').trim().toLowerCase();
  if (mode !== 'address_list' && mode !== 'topic_only') {
    throw new Error('LOG_FILTER_MODE must be address_list or topic_only');
  }
  return mode;
}

function mongoSettings(fileMongo, env) {
  return {
    uri: withAuthSource(env.MONGODB_URI?.trim() || '', env.MONGODB_AUTH_SOURCE?.trim()),
    database: env.MONGODB_DB || fileMongo.database,
    partition: env.MONGODB_PARTITION || fileMongo.partition,
    collectionPattern: env.MONGODB_COLLECTION_PATTERN || fileMongo.collectionPattern,
    batchSize: env.MONGODB_BATCH_SIZE || fileMongo.batchSize,
    flushMs: env.MONGODB_FLUSH_MS || fileMongo.flushMs,
  };
}

function normalizeMongo(mongo = {}) {
  const partition = String(mongo.partition ?? 'monthly').toLowerCase();
  if (!['monthly', 'weekly', 'none'].includes(partition)) {
    throw new Error('mongo.partition must be monthly, weekly, or none');
  }
  const batchSize = mongo.batchSize == null || mongo.batchSize === ''
    ? 500
    : parseInteger(mongo.batchSize, 'mongo.batchSize');
  const flushMs = mongo.flushMs == null || mongo.flushMs === ''
    ? 2000
    : parseInteger(mongo.flushMs, 'mongo.flushMs');
  if (batchSize < 1) throw new Error('mongo.batchSize must be >= 1');
  if (flushMs < 0) throw new Error('mongo.flushMs must be >= 0');
  const database = typeof mongo.database === 'string' && mongo.database.trim()
    ? mongo.database.trim()
    : 'bsc_approvals';
  if (!/^[A-Za-z0-9_-]+$/.test(database)) throw new Error('mongo.database has unsupported characters');
  return {
    uri: typeof mongo.uri === 'string' ? mongo.uri : '',
    database,
    partition,
    collectionPattern: mongo.collectionPattern || defaultCollectionPattern(partition),
    batchSize,
    flushMs,
  };
}

function cliOverrides(cli) {
  const out = {};
  if (cli['chunk-size'] != null) out.chunkSize = cli['chunk-size'];
  if (cli.confirmations != null) out.confirmations = cli.confirmations;
  return out;
}

function collectEndpoints(env) {
  const urls = [];
  if (env.INFURA_BSC_URLS) urls.push(...splitCsv(env.INFURA_BSC_URLS));
  if (env.INFURA_PROJECT_IDS) {
    const template = (env.INFURA_BSC_URL_TEMPLATE || 'https://bsc-mainnet.infura.io/v3/{PROJECT_ID}').trim();
    if (!template.includes('{PROJECT_ID}')) {
      throw new Error('INFURA_BSC_URL_TEMPLATE must include {PROJECT_ID}');
    }
    for (const id of splitCsv(env.INFURA_PROJECT_IDS)) {
      if (/https?:\/\//i.test(id) || id.includes('/')) {
        throw new Error('INFURA_PROJECT_IDS entries must be project ids. Put full URLs in INFURA_BSC_URLS.');
      }
      urls.push(template.replaceAll('{PROJECT_ID}', encodeURIComponent(id)));
    }
  }
  return [...new Set(urls)];
}

function parseTokensJson(raw) {
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error('TOKENS_JSON must be a JSON array of token objects');
  }
  if (!Array.isArray(parsed)) throw new Error('TOKENS_JSON must be a JSON array of token objects');
  return parsed;
}

function normalizeTokens(tokens) {
  if (!Array.isArray(tokens)) throw new Error('tokens must be an array');
  const enabled = [];
  const seen = new Set();
  tokens.forEach((raw, index) => {
    if (raw?.enabled === false) return;
    if (!raw || typeof raw.symbol !== 'string' || raw.symbol.trim() === '') {
      throw new Error(`tokens[${index}] needs a symbol`);
    }
    const symbol = raw.symbol.trim();
    if (typeof raw.address !== 'string' || raw.address.trim() === '') {
      throw new Error(`tokens[${index}] ${symbol} needs an address`);
    }
    let address;
    try {
      address = getAddress(raw.address.trim());
    } catch {
      throw new Error(`tokens[${index}] ${symbol} has an invalid address`);
    }
    const key = address.toLowerCase();
    if (seen.has(key)) throw new Error(`duplicate token address for ${symbol}`);
    seen.add(key);
    let decimals = 18;
    if (raw.decimals != null && raw.decimals !== '') {
      decimals = parseInteger(raw.decimals, `${symbol} decimals`);
      if (decimals < 0 || decimals > 36) {
        throw new Error(`${symbol} decimals must be between 0 and 36`);
      }
    }
    enabled.push({
      symbol,
      name: typeof raw.name === 'string' && raw.name.trim() ? raw.name.trim() : symbol,
      address,
      decimals,
      note: typeof raw.note === 'string' ? raw.note : null,
    });
  });
  return enabled;
}

function normalizeEndpoints(urls) {
  if (!Array.isArray(urls)) throw new Error('endpoints must be an array');
  return urls.map((url, index) => {
    if (typeof url !== 'string' || url.trim() === '') {
      throw new Error(`RPC endpoint #${index} is empty`);
    }
    let parsed;
    try {
      parsed = new URL(url.trim());
    } catch {
      throw new Error(`RPC endpoint #${index} is not a valid URL`);
    }
    if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
      throw new Error(`RPC endpoint #${index} must use http or https`);
    }
    if (parsed.username || parsed.password) {
      throw new Error(`RPC endpoint #${index} must not include a username or password. Use https://bsc-mainnet.infura.io/v3/PROJECT_ID`);
    }
    return parsed.href;
  });
}

function parseInteger(value, name) {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new Error(`${name} must be an integer`);
    return value;
  }
  const text = String(value).trim();
  if (!/^-?\d+$/.test(text)) throw new Error(`${name} must be an integer`);
  const n = Number(text);
  if (!Number.isSafeInteger(n)) throw new Error(`${name} is out of range`);
  return n;
}

function parseBool(value, name) {
  if (typeof value === 'boolean') return value;
  const text = String(value).trim().toLowerCase();
  if (['1', 'true', 'yes', 'on'].includes(text)) return true;
  if (['0', 'false', 'no', 'off'].includes(text)) return false;
  throw new Error(`${name} must be true or false`);
}
