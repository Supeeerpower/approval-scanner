const MAX_PLANNED_CHUNKS = 100_000;

export function nextChunk(lastCompleted, endBlock, chunkSize) {
  if (!Number.isInteger(chunkSize) || chunkSize < 1) {
    throw new Error('chunkSize must be a positive integer');
  }
  if (!Number.isInteger(lastCompleted) || !Number.isInteger(endBlock)) {
    throw new Error('block numbers must be integers');
  }
  const fromBlock = lastCompleted + 1;
  if (fromBlock > endBlock) return null;
  return {
    fromBlock,
    toBlock: Math.min(fromBlock + chunkSize - 1, endBlock),
  };
}

export function planRange(fromBlock, toBlock, chunkSize) {
  if (!Number.isInteger(fromBlock) || !Number.isInteger(toBlock)) {
    throw new Error('block numbers must be integers');
  }
  if (toBlock < fromBlock) return [];
  const count = Math.ceil((toBlock - fromBlock + 1) / chunkSize);
  if (count > MAX_PLANNED_CHUNKS) {
    throw new Error('planRange refuses to materialize this many chunks; walk the range with nextChunk');
  }
  const chunks = [];
  let cursor = fromBlock - 1;
  for (;;) {
    const chunk = nextChunk(cursor, toBlock, chunkSize);
    if (!chunk) break;
    chunks.push(chunk);
    cursor = chunk.toBlock;
  }
  return chunks;
}

export function shrinkChunkSize(current, minChunkSize) {
  if (!Number.isInteger(current) || !Number.isInteger(minChunkSize)) {
    throw new Error('chunk sizes must be integers');
  }
  if (minChunkSize < 1) throw new Error('minChunkSize must be >= 1');
  if (current <= minChunkSize) return minChunkSize;
  return Math.max(minChunkSize, Math.floor(current / 2));
}

export function growChunkSize(current, maxChunkSize) {
  if (!Number.isInteger(current) || !Number.isInteger(maxChunkSize)) {
    throw new Error('chunk sizes must be integers');
  }
  if (current >= maxChunkSize) return maxChunkSize;
  const doubled = current * 2;
  if (!Number.isSafeInteger(doubled)) return maxChunkSize;
  return Math.min(maxChunkSize, doubled);
}

export function noteChunkResult(plan, logCount, limits) {
  const next = { chunkSize: plan.chunkSize, smallStreak: plan.smallStreak };
  if (logCount >= limits.proactiveShrinkAt) {
    next.smallStreak = 0;
    next.chunkSize = shrinkChunkSize(plan.chunkSize, limits.minChunkSize);
    return next;
  }
  if (logCount < limits.growBelow && plan.chunkSize < limits.maxChunkSize) {
    next.smallStreak = plan.smallStreak + 1;
    if (next.smallStreak >= 2) {
      next.chunkSize = growChunkSize(plan.chunkSize, limits.maxChunkSize);
      next.smallStreak = 0;
    }
    return next;
  }
  next.smallStreak = 0;
  return next;
}

export function clampChunk(size, minChunkSize, maxChunkSize) {
  return Math.min(maxChunkSize, Math.max(minChunkSize, size));
}

export function confirmedHead(tip, confirmations) {
  if (!Number.isInteger(tip) || tip < 0) throw new Error('tip must be a non-negative integer');
  if (!Number.isInteger(confirmations) || confirmations < 0) {
    throw new Error('confirmations must be a non-negative integer');
  }
  return Math.max(0, tip - confirmations);
}
