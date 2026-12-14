const PATTERNS = {
  monthly: '{symbol}_{yyyy}_{mm}',
  weekly: '{symbol}_{yyyy}_w{ww}',
  none: '{symbol}',
};

const SAFE_NAME = /[^A-Za-z0-9_]/g;

export function defaultCollectionPattern(partition) {
  const pattern = PATTERNS[partition];
  if (!pattern) throw new Error('partition must be monthly, weekly, or none');
  return pattern;
}

export function formatUnits(amount, decimals) {
  if (!Number.isInteger(decimals) || decimals < 0) throw new Error('decimals must be a non-negative integer');
  const digits = String(amount).replace(/^0+/, '') || '0';
  if (!/^\d+$/.test(digits)) throw new Error('amount must be a non-negative integer string');
  if (decimals === 0) return digits;
  const padded = digits.padStart(decimals + 1, '0');
  const whole = padded.slice(0, -decimals);
  const fraction = padded.slice(-decimals).replace(/0+$/, '');
  return fraction ? `${whole}.${fraction}` : whole;
}

export function toApprovalDocument(event, token = {}) {
  const amount = String(event.value ?? event.amount);
  let timestamp = null;
  if (event.timestamp != null) {
    const date = event.timestamp instanceof Date
      ? event.timestamp
      : new Date(Number(event.timestamp) * 1000);
    if (!Number.isNaN(date.getTime())) timestamp = date;
  }
  const doc = {
    spender: event.spender,
    owner: event.owner,
    amount,
    blockNumber: event.blockNumber,
    timestamp,
    timestampSource: event.timestampSource ?? (timestamp ? 'exact' : null),
    transactionHash: event.transactionHash,
    logIndex: event.logIndex,
  };
  if (token.decimals != null) doc.amountDecimal = formatUnits(amount, token.decimals);
  return doc;
}

export function collectionName({
  symbol,
  timestamp = null,
  partition = 'monthly',
  pattern,
}) {
  const safeSymbol = sanitizeSymbol(symbol);
  const resolved = pattern || defaultCollectionPattern(partition);
  if (partition === 'none') return applyPattern(resolved, { symbol: safeSymbol });
  const date = coerceDate(timestamp);
  if (!date) return `${safeSymbol}_undated`;
  const parts = dateParts(date);
  if (partition === 'weekly') parts.yyyy = parts.weekYear;
  return applyPattern(resolved, { symbol: safeSymbol, ...parts });
}

export function collectionNamesForRange({
  symbol,
  from,
  to,
  partition = 'monthly',
  pattern,
}) {
  const start = coerceDate(from);
  const end = coerceDate(to);
  if (!start || !end) throw new Error('from and to must be dates');
  if (end < start) return [];
  if (partition === 'none') {
    return [collectionName({ symbol, timestamp: start, partition, pattern })];
  }
  if (partition === 'monthly') {
    const names = [];
    const cursor = new Date(Date.UTC(start.getUTCFullYear(), start.getUTCMonth(), 1));
    const last = new Date(Date.UTC(end.getUTCFullYear(), end.getUTCMonth(), 1));
    while (cursor <= last) {
      names.push(collectionName({ symbol, timestamp: cursor, partition, pattern }));
      cursor.setUTCMonth(cursor.getUTCMonth() + 1);
    }
    return names;
  }
  if (partition !== 'weekly') throw new Error('partition must be monthly, weekly, or none');
  const names = [];
  const seen = new Set();
  const cursor = new Date(Date.UTC(start.getUTCFullYear(), start.getUTCMonth(), start.getUTCDate()));
  const last = new Date(Date.UTC(end.getUTCFullYear(), end.getUTCMonth(), end.getUTCDate()));
  while (cursor <= last) {
    const name = collectionName({ symbol, timestamp: cursor, partition, pattern });
    if (!seen.has(name)) {
      seen.add(name);
      names.push(name);
    }
    cursor.setUTCDate(cursor.getUTCDate() + 1);
  }
  return names;
}

export function withAuthSource(uri, authSource) {
  if (!uri || !authSource) return uri || '';
  if (/[?&]authSource=/.test(uri)) return uri;
  return `${uri}${uri.includes('?') ? '&' : '?'}authSource=${encodeURIComponent(authSource)}`;
}

export function redactMongoMessage(message) {
  return String(message ?? 'MongoDB request failed')
    .replace(/mongodb(?:\+srv)?:\/\/\S+/gi, 'mongodb://[redacted]')
    .slice(0, 300);
}

function sanitizeSymbol(symbol) {
  const cleaned = String(symbol ?? '').replace(SAFE_NAME, '_').replace(/^_+|_+$/g, '');
  if (!cleaned) throw new Error('token symbol cannot be used as a collection name');
  return cleaned;
}

function applyPattern(pattern, parts) {
  let name = pattern;
  for (const [key, value] of Object.entries(parts)) {
    name = name.replaceAll(`{${key}}`, value);
  }
  name = name.replace(SAFE_NAME, '_').replace(/^_+|_+$/g, '');
  if (!name || name.length > 120) throw new Error('MongoDB collection name is empty or too long');
  return name;
}

function coerceDate(value) {
  if (value == null) return null;
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : value;
  if (typeof value === 'number') {
    const date = new Date(value > 10_000_000_000 ? value : value * 1000);
    return Number.isNaN(date.getTime()) ? null : date;
  }
  return null;
}

function dateParts(date) {
  const week = isoWeek(date);
  return {
    yyyy: String(date.getUTCFullYear()).padStart(4, '0'),
    mm: String(date.getUTCMonth() + 1).padStart(2, '0'),
    dd: String(date.getUTCDate()).padStart(2, '0'),
    ww: week.ww,
    weekYear: week.yyyy,
  };
}

function isoWeek(date) {
  const utc = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
  const day = utc.getUTCDay() || 7;
  utc.setUTCDate(utc.getUTCDate() + 4 - day);
  const yearStart = new Date(Date.UTC(utc.getUTCFullYear(), 0, 1));
  const week = Math.ceil((((utc - yearStart) / 86_400_000) + 1) / 7);
  return {
    yyyy: String(utc.getUTCFullYear()),
    ww: String(week).padStart(2, '0'),
  };
}
