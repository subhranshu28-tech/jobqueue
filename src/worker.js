import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { defaultDbPath, openDatabase } from './db.js';
import { builtinHandlers, resolveHandler } from './handlers.js';
import { applyFailure } from './logic.js';
import { createRepo } from './repo.js';

function sleep(ms, signal) {
  return new Promise((resolveSleep) => {
    if (ms <= 0) return resolveSleep();
    const timer = setTimeout(done, ms);
    function done() {
      cleanup();
      resolveSleep();
    }
    function cleanup() {
      clearTimeout(timer);
      signal?.removeEventListener('abort', done);
    }
    if (signal?.aborted) return done();
    signal?.addEventListener('abort', done, { once: true });
    return undefined;
  });
}

export class JobProcessor {
  constructor({
    repo,
    handlers = builtinHandlers,
    baseDelayMs = 1000,
    maxDelayMs = 60_000,
    logger = null,
    now = Date.now,
  }) {
    if (!repo) throw new Error('JobProcessor requires a repo');
    this.repo = repo;
    this.handlers = handlers;
    this.baseDelayMs = baseDelayMs;
    this.maxDelayMs = maxDelayMs;
    this.logger = logger;
    this.now = now;
  }

  async processClaimed({ job, attemptId }) {
    try {
      const handler = resolveHandler(job.type, this.handlers);
      const handlerJob = { ...job, attempt: job.attempts };
      const result = await handler(handlerJob, { logger: this.logger });
      const finished = this.now();
      this.repo.completeJob(job.id, attemptId, result, finished);
      this.logger?.info?.(`job ${job.id} (${job.type}) completed on attempt ${job.attempts}`);
      return { jobId: job.id, status: 'completed' };
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      const failedAt = this.now();
      const outcome = applyFailure(job, {
        now: failedAt,
        baseDelayMs: this.baseDelayMs,
        maxDelayMs: this.maxDelayMs,
        error: message,
      });
      this.repo.failJob(job.id, attemptId, outcome, failedAt);
      this.logger?.warn?.(
        `job ${job.id} (${job.type}) failed attempt ${job.attempts}: ${message} `
        + `(next status: ${outcome.status})`,
      );
      return { jobId: job.id, status: outcome.status, error: message };
    }
  }
}

/**
 * Run due jobs until no claimable job remains, then return. Useful for tests,
 * cron jobs, and the CLI `drain` command.
 */
export async function drainOnce({
  repo,
  handlers = builtinHandlers,
  concurrency = 1,
  baseDelayMs = 1000,
  maxDelayMs = 60_000,
  leaseMs = 30_000,
  logger = null,
  now = Date.now,
}) {
  const processor = new JobProcessor({
    repo,
    handlers,
    baseDelayMs,
    maxDelayMs,
    logger,
    now,
  });
  const workerCount = Math.max(1, Math.floor(Number(concurrency) || 1));
  // A drain is a snapshot of due work: retries scheduled after this instant
  // wait for the next drain (or a live worker) instead of racing this pass.
  const cutoff = now();
  let processed = 0;
  let completed = 0;
  let failed = 0;

  async function run() {
    while (true) {
      const claimed = repo.claimDueJob(cutoff, leaseMs);
      if (!claimed) return;
      processed += 1;
      const outcome = await processor.processClaimed(claimed);
      if (outcome.status === 'completed') completed += 1;
      else failed += 1;
    }
  }

  await Promise.all(Array.from({ length: workerCount }, () => run()));
  return { processed, completed, failed };
}

export class Worker {
  constructor({
    repo,
    handlers = builtinHandlers,
    concurrency = 4,
    pollMs = 250,
    leaseMs = 30_000,
    baseDelayMs = 1000,
    maxDelayMs = 60_000,
    logger = null,
    now = Date.now,
  }) {
    if (!repo) throw new Error('Worker requires a repo');
    this.repo = repo;
    this.concurrency = Math.max(1, Math.floor(Number(concurrency) || 1));
    this.pollMs = Math.max(10, Math.floor(Number(pollMs) || 250));
    this.leaseMs = Math.max(1000, Math.floor(Number(leaseMs) || 30_000));
    this.now = now;
    this.processor = new JobProcessor({
      repo,
      handlers,
      baseDelayMs,
      maxDelayMs,
      logger,
      now,
    });
    this.running = false;
    this.abortController = null;
    this.loopPromise = null;
  }

  /** Start the pool. The returned promise resolves after `stop()`. */
  async start() {
    if (this.running) return this.loopPromise;
    this.running = true;
    this.abortController = new AbortController();
    this.loopPromise = Promise.all(
      Array.from({ length: this.concurrency }, () => this.#loop()),
    );
    return this.loopPromise;
  }

  async #loop() {
    while (this.running) {
      const claimed = this.repo.claimDueJob(this.now(), this.leaseMs);
      if (claimed) {
        await this.processor.processClaimed(claimed);
        continue;
      }
      await sleep(this.pollMs, this.abortController.signal);
    }
  }

  /**
   * Stop polling, interrupt the poll sleep, and wait for in-flight handlers.
   * A handler already running is allowed to finish and persist its outcome.
   */
  async stop() {
    if (!this.running && !this.loopPromise) return;
    this.running = false;
    this.abortController?.abort();
    if (this.loopPromise) await this.loopPromise;
    this.loopPromise = null;
  }
}

function envInt(name, fallback, minimum = 1) {
  const value = Number(process.env[name]);
  return Number.isInteger(value) && value >= minimum ? value : fallback;
}

async function main() {
  const dbPath = defaultDbPath();
  const db = openDatabase(dbPath);
  const repo = createRepo(db);
  const worker = new Worker({
    repo,
    concurrency: envInt('WORKER_CONCURRENCY', 4),
    pollMs: envInt('WORKER_POLL_MS', 250, 10),
    leaseMs: envInt('WORKER_LEASE_MS', 30_000, 1000),
    baseDelayMs: envInt('BASE_DELAY_MS', 1000),
    maxDelayMs: envInt('MAX_DELAY_MS', 60_000),
    logger: console,
  });

  let stopping = false;
  async function shutdown(signal) {
    if (stopping) return;
    stopping = true;
    console.log(`[worker] ${signal} received; waiting for in-flight jobs`);
    await worker.stop();
    repo.close();
    console.log('[worker] stopped cleanly');
    process.exit(0);
  }

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  console.log(`[worker] started db=${dbPath} concurrency=${worker.concurrency}`);
  await worker.start();
}

const isMain = process.argv[1]
  && resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isMain) {
  main().catch((error) => {
    console.error('[worker] fatal:', error);
    process.exit(1);
  });
}
