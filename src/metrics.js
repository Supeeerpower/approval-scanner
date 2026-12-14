export class Metrics {
  constructor() {
    this.startedAt = new Date().toISOString();
    this.events = 0;
    this.chunks = 0;
    this.skipped = 0;
    this.shrinks = 0;
    this.errors = 0;
  }

  snapshot(rotator, extra = {}) {
    return {
      pid: process.pid,
      startedAt: this.startedAt,
      updatedAt: new Date().toISOString(),
      events: this.events,
      chunks: this.chunks,
      skippedLogs: this.skipped,
      shrinks: this.shrinks,
      chunkErrors: this.errors,
      backoffs: rotator?.backoffCount ?? 0,
      endpoints: rotator?.stats() ?? [],
      ...extra,
    };
  }
}
