export const DEFAULT_START_BLOCK = 149268;

export function resumeCursor({
  checkpointBlock = null,
  maxObservedBlock = null,
  startBlock = DEFAULT_START_BLOCK,
} = {}) {
  if (checkpointBlock != null) return requireBlock(checkpointBlock, 'checkpoint block');
  if (maxObservedBlock != null) return requireBlock(maxObservedBlock, 'observed block');
  const start = requireBlock(startBlock, 'start block');
  return start - 1;
}

function requireBlock(value, name) {
  if (!Number.isInteger(value) || value < 0) {
    throw new Error(`${name} must be a non-negative integer`);
  }
  return value;
}
