import assert from 'node:assert/strict';
import { test } from 'node:test';
import { spawn } from 'node:child_process';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));

function runCli(args, env) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [
      '--disable-warning=ExperimentalWarning',
      'src/cli.js',
      ...args,
    ], {
      cwd: root,
      env: {
        PATH: process.env.PATH,
        HOME: process.env.HOME,
        ...env,
      },
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk;
    });
    child.on('error', reject);
    child.on('close', (code) => resolve({ code, stdout, stderr, text: `${stdout}\n${stderr}` }));
  });
}

test('help exits cleanly', async () => {
  const result = await runCli(['--help']);
  assert.equal(result.code, 0);
  assert.match(result.stdout, /npm run scan/);
  assert.match(result.stdout, /MONGODB_URI/);
});

test('scan without endpoints fails before any RPC', async () => {
  const result = await runCli(['scan'], { START_BLOCK: '1', MONGODB_URI: 'mongodb://127.0.0.1:1/bsc' });
  assert.equal(result.code, 1);
  assert.match(result.text, /INFURA_BSC_URLS/);
});

test('scan without a Mongo URI fails before connecting', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'bsc-cli-'));
  const result = await runCli(['scan', '--from', '100'], {
    INFURA_BSC_URLS: 'https://bsc-mainnet.infura.io/v3/example',
    DATA_DIR: dir,
  });
  assert.equal(result.code, 1);
  assert.match(result.text, /MONGODB_URI/);
});
