const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

export function toHex(value) {
  const n = typeof value === 'bigint' ? value : BigInt(value);
  if (n < 0n) throw new Error('hex quantity must be non-negative');
  return `0x${n.toString(16)}`;
}

export function fromHex(value) {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value) || value < 0) throw new Error('invalid hex quantity');
    return value;
  }
  if (typeof value === 'bigint') {
    if (value < 0n || value > MAX_SAFE) throw new Error('hex quantity exceeds a safe integer');
    return Number(value);
  }
  if (typeof value !== 'string' || !/^0x[0-9a-fA-F]+$/.test(value)) {
    throw new Error('expected a hex quantity');
  }
  const n = BigInt(value);
  if (n > MAX_SAFE) throw new Error('hex quantity exceeds a safe integer');
  return Number(n);
}
