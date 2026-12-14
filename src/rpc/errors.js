const RANGE_TOO_LARGE = [
  /more than \d+ results/,
  /too many results/,
  /response size/,
  /log response size/,
  /query returned more/,
  /block range .{0,80}(exceed|too (large|big|wide))/,
  /exceeds? (the )?max(imum)? (block )?range/,
  /query timeout/,
  /requested range is too (large|wide|big)/,
];

const QUOTA = /payment required|daily request (?:count|limit) exceeded|credits exceeded|project id request rate exceeded|quota exceeded/;

export function classifyRpcFailure({ status, code, message } = {}) {
  const msg = String(message ?? '').toLowerCase();

  if (RANGE_TOO_LARGE.some((pattern) => pattern.test(msg))) {
    return { retryable: false, shrink: true, suggestShrink: false, isolate: false, reason: 'range_too_large' };
  }

  if (code === -32005 && /result|range|log|timeout|10000|10,000/.test(msg)) {
    return { retryable: false, shrink: true, suggestShrink: false, isolate: false, reason: 'range_too_large' };
  }

  if (
    status === 402
    || QUOTA.test(msg)
    || code === -32005
    || /limit exceeded/.test(msg)
  ) {
    return { retryable: true, shrink: false, suggestShrink: false, isolate: true, reason: 'quota_exhausted' };
  }

  if (status === 429 || code === 429 || /rate limit|too many requests/.test(msg)) {
    return { retryable: true, shrink: false, suggestShrink: false, isolate: false, reason: 'rate_limited' };
  }

  if (status >= 500 && status <= 599) {
    return { retryable: true, shrink: false, suggestShrink: false, isolate: false, reason: 'upstream' };
  }

  if (status === 408 || /timed out|timeout|etimedout/.test(msg)) {
    return { retryable: true, shrink: false, suggestShrink: true, isolate: false, reason: 'timeout' };
  }

  if (code === -32603) {
    return { retryable: true, shrink: false, suggestShrink: false, isolate: false, reason: 'upstream' };
  }

  if (/header not found|unknown block|block not found/.test(msg)) {
    return { retryable: true, shrink: false, suggestShrink: false, isolate: false, reason: 'upstream' };
  }

  if (status === 401 || status === 403 || /invalid project id|invalid project|project id/.test(msg)) {
    return { retryable: true, shrink: false, suggestShrink: false, isolate: true, reason: 'endpoint_disabled' };
  }

  return { retryable: false, shrink: false, suggestShrink: false, isolate: false, reason: 'fatal' };
}

export function sanitizeMessage(message) {
  return String(message ?? '')
    .replace(/https?:\/\/\S+/gi, '[url]')
    .replace(/\/v3\/[A-Za-z0-9._~-]+/g, '/v3/[redacted]')
    .slice(0, 300);
}

export class RpcError extends Error {
  constructor(message, classification = {}) {
    super(sanitizeMessage(message));
    this.name = 'RpcError';
    this.classification = {
      retryable: false,
      shrink: false,
      suggestShrink: false,
      isolate: false,
      reason: 'fatal',
      status: undefined,
      code: undefined,
      retryAfterMs: null,
      ...classification,
    };
  }
}

export function msUntilNextUtcMidnight(now, random = Math.random) {
  const date = new Date(now);
  const next = Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate() + 1);
  const base = Math.max(0, next - now);
  const jitterCap = Math.min(5_000, base);
  const jitter = Math.round(jitterCap * random());
  return Math.max(1, base + jitter);
}

export function retryAfterMs(header, now = Date.now()) {
  if (header == null || header === '') return null;
  const seconds = Number(header);
  if (Number.isFinite(seconds) && seconds >= 0) {
    return Math.min(Math.round(seconds * 1000), 120_000);
  }
  const when = Date.parse(String(header));
  if (Number.isNaN(when)) return null;
  return Math.min(Math.max(0, when - now), 120_000);
}
