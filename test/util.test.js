import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mapPool } from '../src/util.js';
import { EventEmitter } from 'node:events';
import { bindShutdown } from '../src/cli.js';
import { captureLogger } from './helpers.js';

test('mapPool keeps a concurrency cap', async () => {
  let active = 0;
  let maxActive = 0;
  const values = await mapPool([1, 2, 3, 4], 2, async (value) => {
    active += 1;
    maxActive = Math.max(maxActive, active);
    await new Promise((resolve) => {
      setTimeout(resolve, 5);
    });
    active -= 1;
    return value * 2;
  });
  assert.deepEqual(values, [2, 4, 6, 8]);
  assert.equal(maxActive, 2);
});

test('shutdown signals abort the scan controller', () => {
  const emitter = new EventEmitter();
  const controller = new AbortController();
  const logs = captureLogger();
  const unbind = bindShutdown(controller, logs.logger, emitter);
  emitter.emit('SIGTERM');
  assert.equal(controller.signal.aborted, true);
  unbind();
});
