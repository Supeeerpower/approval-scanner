import { readFile, mkdir, readdir, rm } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { atomicWriteFile } from './atomic.js';

export function emptyCheckpoint(chainId) {
  return {
    version: 1,
    chainId,
    updatedAt: null,
    ndjsonBytes: 0,
    tokens: {},
  };
}

export function coerceCheckpoint(raw, chainId) {
  if (raw == null) return emptyCheckpoint(chainId);
  if (raw.version !== 1) {
    throw new Error(`unsupported checkpoint version ${raw.version}`);
  }
  const ndjsonBytes = raw.ndjsonBytes ?? 0;
  if (!Number.isInteger(ndjsonBytes) || ndjsonBytes < 0) {
    throw new Error('checkpoint ndjsonBytes must be a non-negative integer');
  }
  if (raw.tokens != null && (typeof raw.tokens !== 'object' || Array.isArray(raw.tokens))) {
    throw new Error('checkpoint tokens must be an object');
  }
  return {
    version: 1,
    chainId: raw.chainId ?? chainId,
    updatedAt: raw.updatedAt ?? null,
    ndjsonBytes,
    tokens: raw.tokens ?? {},
  };
}

export async function loadCheckpoint(path, chainId) {
  let raw;
  try {
    raw = await readFile(path, 'utf8');
  } catch (error) {
    if (error.code === 'ENOENT') return emptyCheckpoint(chainId);
    throw error;
  }
  try {
    return coerceCheckpoint(JSON.parse(raw), chainId);
  } catch (error) {
    throw new Error(`cannot read checkpoint ${path}: ${error.message}`);
  }
}

export async function saveCheckpoint(path, checkpoint) {
  await mkdir(dirname(path), { recursive: true });
  const body = `${JSON.stringify(checkpoint, null, 2)}\n`;
  await atomicWriteFile(path, body);
}

export async function cleanupTempFiles(dir) {
  let names = [];
  try {
    names = await readdir(dir);
  } catch (error) {
    if (error.code === 'ENOENT') return;
    throw error;
  }
  await Promise.all(names.map(async (name) => {
    if (name.endsWith('.tmp') || name.startsWith('.partial-')) {
      await rm(join(dir, name), { force: true });
    }
  }));
}

export async function resetScanData(dataDir, cwd = process.cwd()) {
  const resolved = resolve(dataDir);
  if (resolved === resolve(cwd) || resolved === resolve('/')) {
    throw new Error(`Refusing to reset ${resolved}`);
  }
  await rm(resolved, { recursive: true, force: true });
  await mkdir(resolved, { recursive: true });
}
