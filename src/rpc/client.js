import { toHex } from '../hex.js';
import { noopLogger } from '../util.js';
import { RpcError, classifyRpcFailure, retryAfterMs } from './errors.js';

const DEFAULT_MAX_BODY_BYTES = 32 * 1024 * 1024;

export class RpcClient {
  constructor({
    rotator,
    fetchImpl = globalThis.fetch,
    timeoutMs = 20_000,
    maxBodyBytes = DEFAULT_MAX_BODY_BYTES,
    logger = noopLogger,
    signal,
  }) {
    this.rotator = rotator;
    this.fetchImpl = fetchImpl;
    this.timeoutMs = timeoutMs;
    this.maxBodyBytes = maxBodyBytes;
    this.logger = logger;
    this.signal = signal;
    this.nextId = 1;
  }

  async call(method, params) {
    const id = this.nextId;
    this.nextId += 1;
    return this.raw({ jsonrpc: '2.0', id, method, params });
  }

  async batch(calls) {
    const payload = calls.map((call, index) => ({
      jsonrpc: '2.0',
      id: index + 1,
      method: call.method,
      params: call.params,
    }));
    return this.raw(payload);
  }

  async getChainId() {
    const response = await this.call('eth_chainId', []);
    return response.result;
  }

  async getBlockNumber() {
    const response = await this.call('eth_blockNumber', []);
    return response.result;
  }

  async getLogs({ address, fromBlock, toBlock, topics }) {
    const started = Date.now();
    const filter = {
      fromBlock: toHex(fromBlock),
      toBlock: toHex(toBlock),
      topics,
    };
    if (address != null) filter.address = address;
    const response = await this.call('eth_getLogs', [filter]);
    return {
      result: response.result,
      latencyMs: Date.now() - started,
      endpointLabel: response.endpointLabel,
    };
  }

  async raw(payload) {
    const body = JSON.stringify(payload);
    return this.rotator.request(async (endpoint) => {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), this.timeoutMs);
      const onAbort = () => controller.abort();
      this.signal?.addEventListener('abort', onAbort, { once: true });
      const started = Date.now();
      try {
        let response;
        try {
          response = await this.fetchImpl(endpoint.url, {
            method: 'POST',
            headers: {
              'content-type': 'application/json',
              accept: 'application/json',
              'user-agent': 'bsc-approval-scanner/1.0',
            },
            body,
            signal: controller.signal,
            redirect: 'error',
          });
        } catch (error) {
          if (this.signal?.aborted) {
            throw new RpcError('aborted', { reason: 'aborted' });
          }
          if (error?.name === 'AbortError') {
            throw new RpcError('timeout', {
              retryable: true,
              suggestShrink: true,
              reason: 'timeout',
            });
          }
          throw new RpcError('network_error', { retryable: true, reason: 'upstream' });
        }

        const latencyMs = Date.now() - started;
        const text = await readBodyLimited(response, this.maxBodyBytes);
        let parsed = null;
        if (text) {
          try {
            parsed = JSON.parse(text);
          } catch {
            throw new RpcError('invalid_json', {
              retryable: true,
              reason: 'upstream',
              status: response.status,
            });
          }
        }

        if (response.status === 429) {
          throw new RpcError('rate_limited', {
            retryable: true,
            reason: 'rate_limited',
            status: 429,
            retryAfterMs: retryAfterMs(response.headers.get('retry-after')),
          });
        }
        if (response.status >= 500) {
          throw new RpcError(`http_${response.status}`, {
            retryable: true,
            reason: 'upstream',
            status: response.status,
          });
        }
        if (!response.ok) {
          const message = rpcMessage(parsed) || `http_${response.status}`;
          const classification = classifyRpcFailure({
            status: response.status,
            code: parsed?.error?.code,
            message,
          });
          throw new RpcError(message, { ...classification, status: response.status, code: parsed?.error?.code });
        }

        if (Array.isArray(parsed)) {
          return { batch: parsed, latencyMs, endpointLabel: endpoint.label };
        }
        if (parsed?.error) {
          const classification = classifyRpcFailure({
            status: response.status,
            code: parsed.error.code,
            message: parsed.error.message,
          });
          throw new RpcError(parsed.error.message || 'rpc_error', {
            ...classification,
            code: parsed.error.code,
          });
        }
        return {
          result: parsed?.result,
          latencyMs,
          endpointLabel: endpoint.label,
        };
      } finally {
        clearTimeout(timer);
        this.signal?.removeEventListener('abort', onAbort);
      }
    });
  }
}

function rpcMessage(parsed) {
  if (!parsed || typeof parsed !== 'object') return '';
  if (typeof parsed.error?.message === 'string') return parsed.error.message;
  if (typeof parsed.message === 'string') return parsed.message;
  return '';
}

async function readBodyLimited(response, maxBytes) {
  const declared = Number(response.headers.get('content-length'));
  if (Number.isFinite(declared) && declared > maxBytes) {
    await response.body?.cancel?.();
    throw new RpcError('response_too_large', {
      shrink: true,
      reason: 'range_too_large',
      status: response.status,
    });
  }
  if (!response.body || typeof response.body.getReader !== 'function') {
    const text = await response.text();
    if (Buffer.byteLength(text) > maxBytes) {
      throw new RpcError('response_too_large', { shrink: true, reason: 'range_too_large' });
    }
    return text;
  }
  const reader = response.body.getReader();
  const chunks = [];
  let received = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    received += value.byteLength;
    if (received > maxBytes) {
      await reader.cancel();
      throw new RpcError('response_too_large', { shrink: true, reason: 'range_too_large' });
    }
    chunks.push(Buffer.from(value));
  }
  return Buffer.concat(chunks).toString('utf8');
}
