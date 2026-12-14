import { open, rename } from 'node:fs/promises';
import { dirname } from 'node:path';

export async function writeFull(fh, buffer) {
  let offset = 0;
  while (offset < buffer.length) {
    const { bytesWritten } = await fh.write(buffer, offset, buffer.length - offset);
    if (!bytesWritten) throw new Error('short write');
    offset += bytesWritten;
  }
}

export async function writeFullAt(fh, buffer, position, length = buffer.length) {
  let offset = 0;
  let pos = position;
  while (offset < length) {
    const { bytesWritten } = await fh.write(buffer, offset, length - offset, pos);
    if (!bytesWritten) throw new Error('short write');
    offset += bytesWritten;
    pos += bytesWritten;
  }
}

export async function atomicWriteFile(path, contents) {
  const tmp = `${path}.${process.pid}.tmp`;
  const fh = await open(tmp, 'w');
  try {
    await writeFull(fh, Buffer.from(contents));
    await fh.sync();
  } finally {
    await fh.close();
  }
  await rename(tmp, path);
  await syncDirectory(dirname(path));
}

async function syncDirectory(dir) {
  let fh;
  try {
    fh = await open(dir, 'r');
    await fh.sync();
  } catch {
    // Directory fsync is best-effort. Some filesystems reject it.
  } finally {
    await fh?.close();
  }
}
