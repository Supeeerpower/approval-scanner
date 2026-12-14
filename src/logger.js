import pino from 'pino';

export function createLogger({ level = 'info', pretty } = {}) {
  const usePretty = pretty ?? Boolean(process.stdout.isTTY);
  const options = {
    level,
    base: { service: 'bsc-approval-scanner' },
    timestamp: pino.stdTimeFunctions.isoTime,
    redact: {
      paths: ['url', 'endpointUrl', 'projectId', 'req', 'headers', 'apiKey', 'authorization'],
      censor: '[redacted]',
    },
  };
  if (!usePretty) return pino(options);
  return pino({
    ...options,
    transport: {
      target: 'pino-pretty',
      options: {
        colorize: true,
        translateTime: 'SYS:standard',
        ignore: 'pid,hostname',
      },
    },
  });
}
