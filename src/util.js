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

export function sleep(ms, signal) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new ScanAbort());
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new ScanAbort());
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
