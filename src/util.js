export class ScanAbort extends Error {
  constructor(message = 'aborted') {
    super(message);
    this.name = 'ScanAbort';
  }
}

export function isScanAbort(error) {
  return error instanceof ScanAbort
    || error?.name === 'ScanAbort'
    || error?.classification?.reason === 'aborted';
}

export function sleep(ms, signal, options = {}) {
  if (ms <= 0) return Promise.resolve();
  const unref = options?.unref === true;
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new ScanAbort());
      return;
    }
    let hold;
    const finish = (error) => {
      if (hold) clearInterval(hold);
      signal?.removeEventListener('abort', onAbort);
      if (error) reject(error);
      else resolve();
    };
    const timer = setTimeout(() => finish(), ms);
    if (unref && typeof timer.unref === 'function') {
      timer.unref();
      hold = setInterval(() => {}, 2 ** 30);
    }
    const onAbort = () => {
      clearTimeout(timer);
      finish(new ScanAbort());
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

const noop = () => {};

export const noopLogger = {
  info: noop,
  warn: noop,
  error: noop,
  debug: noop,
  child() {
    return this;
  },
};

export async function mapPool(items, limit, fn) {
  if (!Number.isInteger(limit) || limit < 1) {
    throw new Error('pool limit must be a positive integer');
  }
  const results = new Array(items.length);
  let next = 0;
  const worker = async () => {
    for (;;) {
      const current = next;
      next += 1;
      if (current >= items.length) return;
      results[current] = await fn(items[current], current);
    }
  };
  const workers = Math.min(limit, items.length);
  await Promise.all(Array.from({ length: workers }, () => worker()));
  return results;
}

export function isFatalFsError(error) {
  return error?.code === 'ENOSPC'
    || error?.code === 'EROFS'
    || error?.code === 'EACCES'
    || error?.code === 'EPERM';
}
