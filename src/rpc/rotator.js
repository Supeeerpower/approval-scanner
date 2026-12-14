import { ScanAbort, noopLogger, sleep as defaultSleep } from '../util.js';

export class Semaphore {
  constructor(max) {
    if (!Number.isInteger(max) || max < 1) {
      throw new Error('maxConcurrent must be a positive integer');
    }
    this.max = max;
    this.active = 0;
    this.waiters = [];
  }

  acquire() {
    if (this.active < this.max) {
      this.active += 1;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.waiters.push(resolve);
    });
  }

  release() {
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter();
      return;
    }
    this.active = Math.max(0, this.active - 1);
  }
}

export class IntervalLimiter {
  constructor(maxRps, { now = Date.now, sleep } = {}) {
    if (!(maxRps > 0)) throw new Error('maxRps must be greater than 0');
    this.minIntervalMs = 1000 / maxRps;
    this.now = now;
    this.sleep = sleep;
    this.nextAt = 0;
    this.chain = Promise.resolve();
  }

  acquire(signal) {
    const run = this.chain.then(async () => {
      const now = this.now();
      const wait = Math.max(0, this.nextAt - now);
      this.nextAt = Math.max(this.nextAt, now) + this.minIntervalMs;
      if (wait >= 1) await this.sleep(wait, signal);
    });
    this.chain = run.then(() => {}, () => {});
    return run;
  }
}

export function computeBackoffMs(attempt, baseMs, capMs, random = Math.random) {
  if (!Number.isInteger(attempt) || attempt < 1) throw new Error('attempt must be an integer >= 1');
  if (!(baseMs > 0) || !(capMs > 0)) throw new Error('backoff bounds must be positive');
  const exp = Math.min(capMs, baseMs * 2 ** (attempt - 1));
  const withJitter = exp + exp * 0.2 * random();
  return Math.round(Math.min(capMs, withJitter));
}

export function publicEndpointLabel(url, index) {
  try {
    return `${new URL(url).host}#${index}`;
  } catch {
    return `endpoint#${index}`;
  }
}

export class EndpointRotator {
  constructor({
    urls,
    maxRps,
    globalMaxRps,
    maxConcurrent,
    maxAttempts,
    backoffBaseMs,
    backoffCapMs,
    circuitFailureThreshold,
    circuitCooldownMs,
    rateLimitCooldownMs,
    now = Date.now,
    sleep,
    random = Math.random,
    signal,
    logger = noopLogger,
  }) {
    if (!Array.isArray(urls) || urls.length === 0) {
      throw new Error('at least one RPC endpoint is required');
    }
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new Error('maxAttempts must be a positive integer');
    }
    if (!Number.isInteger(circuitFailureThreshold) || circuitFailureThreshold < 1) {
      throw new Error('circuitFailureThreshold must be a positive integer');
    }
    this.maxAttempts = maxAttempts;
    this.backoffBaseMs = backoffBaseMs;
    this.backoffCapMs = backoffCapMs;
    this.circuitFailureThreshold = circuitFailureThreshold;
    this.circuitCooldownMs = circuitCooldownMs;
    this.rateLimitCooldownMs = rateLimitCooldownMs;
    this.now = now;
    this.sleep = sleep ?? defaultSleep;
    this.random = random;
    this.signal = signal;
    this.logger = logger;
    this.useSeq = 0;
    this.backoffCount = 0;
    this.semaphore = new Semaphore(maxConcurrent);
    const timing = { now, sleep: this.sleep };
    this.globalLimiter = new IntervalLimiter(globalMaxRps ?? maxRps * urls.length, timing);
    this.endpoints = urls.map((url, index) => ({
      url,
      index,
      label: publicEndpointLabel(url, index),
      limiter: new IntervalLimiter(maxRps, timing),
      requests: 0,
      successes: 0,
      failures: 0,
      rateLimits: 0,
      circuitOpens: 0,
      consecutiveFailures: 0,
      openUntil: 0,
      rateLimitUntil: 0,
      useSeq: 0,
    }));
  }

  isReady(endpoint, now = this.now()) {
    return endpoint.openUntil <= now && endpoint.rateLimitUntil <= now;
  }

  stats() {
    const now = this.now();
    return this.endpoints.map((endpoint) => ({
      label: endpoint.label,
      requests: endpoint.requests,
      successes: endpoint.successes,
      failures: endpoint.failures,
      rateLimits: endpoint.rateLimits,
      circuitOpens: endpoint.circuitOpens,
      cooling: !this.isReady(endpoint, now),
    }));
  }

  async pickEndpoint() {
    for (;;) {
      if (this.signal?.aborted) throw new ScanAbort();
      const now = this.now();
      const ready = this.endpoints.filter((endpoint) => this.isReady(endpoint, now));
      if (ready.length > 0) {
        ready.sort((a, b) => a.useSeq - b.useSeq || a.index - b.index);
        const chosen = ready[0];
        this.useSeq += 1;
        chosen.useSeq = this.useSeq;
        return chosen;
      }
      const soonest = Math.min(...this.endpoints.map((endpoint) => (
        Math.max(endpoint.openUntil, endpoint.rateLimitUntil)
      )));
      const wait = Math.max(1, soonest - now);
      this.logger.warn({ waitMs: wait }, 'all endpoints cooling down');
      await this.sleep(wait, this.signal);
    }
  }

  noteFailure(endpoint, classification) {
    endpoint.failures += 1;
    if (classification.reason === 'rate_limited') {
      endpoint.rateLimits += 1;
      const pause = Math.max(this.rateLimitCooldownMs, classification.retryAfterMs ?? 0);
      endpoint.rateLimitUntil = this.now() + pause;
      this.logger.warn({
        endpoint: endpoint.label,
        cooldownMs: pause,
        retryAfterMs: classification.retryAfterMs ?? null,
      }, 'endpoint rate limited');
    }
    endpoint.consecutiveFailures += 1;
    if (endpoint.consecutiveFailures >= this.circuitFailureThreshold) {
      endpoint.openUntil = Math.max(endpoint.openUntil, this.now() + this.circuitCooldownMs);
      endpoint.consecutiveFailures = 0;
      endpoint.circuitOpens += 1;
      this.logger.warn({
        endpoint: endpoint.label,
        cooldownMs: this.circuitCooldownMs,
      }, 'endpoint circuit opened');
    }
  }

  async request(fn) {
    let attempt = 0;
    for (;;) {
      const endpoint = await this.pickEndpoint();
      await this.semaphore.acquire();
      let retry = false;
      try {
        await endpoint.limiter.acquire(this.signal);
        await this.globalLimiter.acquire(this.signal);
        endpoint.requests += 1;
        try {
          const value = await fn(endpoint);
          endpoint.successes += 1;
          endpoint.consecutiveFailures = 0;
          return value;
        } catch (error) {
          if (error?.name === 'ScanAbort' || error?.classification?.reason === 'aborted') throw error;
          const classification = error.classification ?? {
            retryable: false,
            shrink: false,
            suggestShrink: false,
            reason: 'fatal',
          };
          if (!classification.shrink) this.noteFailure(endpoint, classification);
          this.logger.warn({
            endpoint: endpoint.label,
            reason: classification.reason,
            message: error.message,
          }, 'rpc request failed');
          const exhausted = attempt >= this.maxAttempts - 1;
          if (classification.shrink || !classification.retryable || exhausted) throw error;
          retry = this.isReady(endpoint);
          attempt += 1;
        }
      } finally {
        this.semaphore.release();
      }
      if (retry) {
        const delay = computeBackoffMs(attempt, this.backoffBaseMs, this.backoffCapMs, this.random);
        this.backoffCount += 1;
        this.logger.warn({ attempt, delayMs: delay }, 'backing off before retry');
        await this.sleep(delay, this.signal);
      }
    }
  }
}
