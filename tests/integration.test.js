import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import test from 'node:test';
import { openDatabase } from '../src/db.js';
import { createRepo } from '../src/repo.js';
import { Worker, drainOnce } from '../src/worker.js';

async function withRepo(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'jobqueue-integration-'));
  const db = openDatabase(join(dir, 'queue.db'));
  const repo = createRepo(db);
  try {
    await fn(repo);
  } finally {
    repo.close();
    rmSync(dir, { recursive: true, force: true });
  }
}

const fastOptions = {
  concurrency: 1,
  baseDelayMs: 5,
  maxDelayMs: 20,
  leaseMs: 1000,
};

test('enqueue -> drain -> completed persists an auditable success attempt', async () => {
  await withRepo(async (repo) => {
    const job = repo.enqueue({ type: 'echo', payload: { message: 'hello' } });
    assert.equal(job.status, 'pending');

    const result = await drainOnce({ repo, ...fastOptions });
    assert.deepEqual(result, { processed: 1, completed: 1, failed: 0 });

    const { job: done, attempts } = repo.getJobDetail(job.id);
    assert.equal(done.status, 'completed');
    assert.equal(done.attempts, 1);
    assert.equal(done.payload.message, 'hello');
    assert.equal(attempts.length, 1);
    assert.equal(attempts[0].status, 'success');
    assert.deepEqual(attempts[0].result, { echoed: { message: 'hello' }, jobId: job.id });
    assert.ok(Number.isInteger(attempts[0].finishedAt));
  });
});

test('fail_once retries after deterministic backoff and then succeeds', async () => {
  await withRepo(async (repo) => {
    const job = repo.enqueue({ type: 'fail_once', maxAttempts: 3 });
    const first = await drainOnce({ repo, ...fastOptions });
    assert.deepEqual(first, { processed: 1, completed: 0, failed: 1 });

    const afterFailure = repo.getJob(job.id);
    assert.equal(afterFailure.status, 'pending');
    assert.equal(afterFailure.attempts, 1);
    assert.match(afterFailure.lastError, /first attempt fails/);
    assert.ok(afterFailure.runAt > Date.now() - 1000);

    await sleep(15);
    const second = await drainOnce({ repo, ...fastOptions });
    assert.deepEqual(second, { processed: 1, completed: 1, failed: 0 });

    const { job: done, attempts } = repo.getJobDetail(job.id);
    assert.equal(done.status, 'completed');
    assert.equal(done.attempts, 2);
    assert.deepEqual(attempts.map((attempt) => attempt.status), ['failure', 'success']);
    assert.equal(attempts[0].error, 'fail_once: first attempt fails by design');
  });
});

test('always_fail reaches max attempts, dead-letters, and can be retried', async () => {
  await withRepo(async (repo) => {
    const job = repo.enqueue({ type: 'always_fail', maxAttempts: 2 });
    await drainOnce({ repo, ...fastOptions });
    await sleep(15);
    const result = await drainOnce({ repo, ...fastOptions });
    assert.deepEqual(result, { processed: 1, completed: 0, failed: 1 });

    const { job: dead, attempts } = repo.getJobDetail(job.id);
    assert.equal(dead.status, 'dead');
    assert.equal(dead.attempts, 2);
    assert.deepEqual(attempts.map((attempt) => attempt.status), ['failure', 'failure']);

    const stats = repo.getStats();
    assert.equal(stats.dead, 1);
    assert.equal(stats.deadLetters, 1);
    assert.equal(stats.attempts, 2);
    const deadLetter = repo.raw.prepare('SELECT * FROM dead_letters WHERE job_id = ?').get(job.id);
    assert.equal(deadLetter.attempts, 2);

    const retried = repo.retryJob(job.id);
    assert.equal(retried.status, 'pending');
    assert.equal(retried.attempts, 0);
    assert.equal(repo.getJobDetail(job.id).attempts.length, 2);
  });
});

test('worker.stop waits for an in-flight handler before returning', async () => {
  await withRepo(async (repo) => {
    let release;
    let markStarted;
    const started = new Promise((resolve) => { markStarted = resolve; });
    const gate = new Promise((resolve) => { release = resolve; });
    const handlers = {
      async slow(job) {
        markStarted();
        await gate;
        return { finished: job.id };
      },
    };
    const worker = new Worker({
      repo,
      handlers,
      concurrency: 1,
      pollMs: 100,
      baseDelayMs: 5,
      leaseMs: 1000,
    });
    const job = repo.enqueue({ type: 'slow' });
    const running = worker.start();
    await started;

    const stopping = worker.stop();
    setTimeout(release, 25);
    await stopping;
    await running;

    const { job: done } = repo.getJobDetail(job.id);
    assert.equal(done.status, 'completed');
    assert.equal(done.attempts, 1);
  });
});
