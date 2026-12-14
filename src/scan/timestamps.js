export const CREDIT_GET_LOGS = 255;
export const CREDIT_BLOCK_CALL = 80;
export const RESIDUAL_SECONDS = 2;

export function interpolateTimestamp(block, left, right) {
  if (block <= left.block) return left.time;
  if (block >= right.block) return right.time;
  const span = right.block - left.block;
  if (span <= 0) return left.time;
  const raw = left.time + ((block - left.block) / span) * (right.time - left.time);
  const rounded = Math.round(raw);
  return Math.min(right.time, Math.max(left.time, rounded));
}

export function segmentRate(left, right) {
  const gap = right.block - left.block;
  if (gap <= 0) return 0;
  return (right.time - left.time) / gap;
}

export function shouldSubdivide(left, right, { spacing, previousRate }) {
  const gap = right.block - left.block;
  if (gap <= 1) return false;
  if (gap > spacing) return true;
  if (previousRate == null || gap <= 32) return false;
  const rate = segmentRate(left, right);
  const scale = Math.max(Math.abs(previousRate), 0.05);
  return Math.abs(rate - previousRate) / scale > 0.25;
}

export function assignBlockTimestamps(blockNumbers, anchors) {
  const sortedAnchors = [...anchors].sort((a, b) => a.block - b.block);
  const anchorAt = new Map(sortedAnchors.map((anchor) => [anchor.block, anchor.time]));
  const blocks = [...new Set(blockNumbers)].sort((a, b) => a - b);
  const out = new Map();
  let previous = sortedAnchors.length ? sortedAnchors[0].time : 0;
  for (const block of blocks) {
    if (anchorAt.has(block)) {
      const timestamp = Math.max(previous, anchorAt.get(block));
      out.set(block, { timestamp, timestampSource: 'exact' });
      previous = timestamp;
      continue;
    }
    const rightIndex = sortedAnchors.findIndex((anchor) => anchor.block >= block);
    const right = rightIndex === -1 ? sortedAnchors.at(-1) : sortedAnchors[rightIndex];
    const left = rightIndex <= 0 ? sortedAnchors[0] : sortedAnchors[rightIndex - 1];
    let timestamp = interpolateTimestamp(block, left, right);
    if (timestamp < previous) timestamp = previous;
    if (right && timestamp > right.time) timestamp = right.time;
    out.set(block, { timestamp, timestampSource: 'interpolated' });
    previous = timestamp;
  }
  return out;
}

export async function refineAnchors({
  fromBlock,
  toBlock,
  cached = null,
  spacing,
  previousRate = null,
  fetchTimes,
}) {
  const anchors = [];
  const needed = [];
  if (cached && (cached.block === fromBlock || cached.block === fromBlock - 1)) {
    anchors.push({ block: cached.block, time: cached.time });
  } else {
    needed.push(fromBlock);
  }
  if (!anchors.some((anchor) => anchor.block === toBlock) && !needed.includes(toBlock)) {
    needed.push(toBlock);
  }
  if (needed.length > 0) {
    const fetched = await fetchTimes(needed);
    if (!fetched) return { anchors: [], previousRate, failed: true };
    anchors.push(...fetched);
  }
  anchors.sort((a, b) => a.block - b.block);
  if (anchors.length === 0) return { anchors: [], previousRate, failed: true };

  const segments = [];
  for (let index = 1; index < anchors.length; index += 1) {
    segments.push({ left: anchors[index - 1], right: anchors[index], done: false });
  }

  let probes = 0;
  while (probes < 12) {
    const segment = segments.find((item) => (
      !item.done && shouldSubdivide(item.left, item.right, { spacing, previousRate })
    ));
    if (!segment) break;
    const mid = Math.floor((segment.left.block + segment.right.block) / 2);
    if (mid <= segment.left.block || mid >= segment.right.block) {
      segment.done = true;
      continue;
    }
    probes += 1;
    const fetched = await fetchTimes([mid]);
    const got = fetched?.[0];
    if (!got) {
      segment.done = true;
      continue;
    }
    const residual = Math.abs(got.time - interpolateTimestamp(mid, segment.left, segment.right));
    const gap = segment.right.block - segment.left.block;
    const index = segments.indexOf(segment);
    if (residual <= RESIDUAL_SECONDS || gap <= spacing) {
      if (residual <= RESIDUAL_SECONDS && gap > spacing) {
        segments.splice(
          index,
          1,
          { left: segment.left, right: got, done: true },
          { left: got, right: segment.right, done: true },
        );
      } else {
        segment.done = true;
      }
      continue;
    }
    segments.splice(
      index,
      1,
      { left: segment.left, right: got, done: false },
      { left: got, right: segment.right, done: false },
    );
  }

  const finalAnchors = [];
  const seen = new Set();
  for (const segment of segments) {
    for (const point of [segment.left, segment.right]) {
      if (seen.has(point.block)) continue;
      seen.add(point.block);
      finalAnchors.push(point);
    }
  }
  if (finalAnchors.length === 0 && anchors.length > 0) {
    finalAnchors.push(...anchors);
  }
  finalAnchors.sort((a, b) => a.block - b.block);
  const last = finalAnchors.at(-1);
  const before = finalAnchors.at(-2);
  const rate = last && before ? segmentRate(before, last) : previousRate;
  return { anchors: finalAnchors, previousRate: rate, failed: false };
}

export function estimateCredits({ timestampMode, chunkSize, pollIntervalMs }) {
  const anchorCalls = timestampMode === 'exact'
    ? chunkSize
    : timestampMode === 'none'
      ? 0
      : 1;
  const perChunk = CREDIT_GET_LOGS + anchorCalls * CREDIT_BLOCK_CALL;
  const chunksPerDay = (86_400 / 0.45) / Math.max(1, chunkSize);
  const pollsPerDay = 86_400 / Math.max(0.001, pollIntervalMs / 1000);
  const perDay = Math.round(perChunk * chunksPerDay + pollsPerDay * CREDIT_BLOCK_CALL);
  return { perChunk, perDay, anchorCalls };
}
