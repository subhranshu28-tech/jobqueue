import { randomUUID } from 'node:crypto';
import {
  claimJob,
  validateEnqueue,
  validateListQuery,
} from './logic.js';

export class JobNotFoundError extends Error {
  constructor(id) {
    super(`job not found: ${id}`);
    this.name = 'JobNotFoundError';
    this.statusCode = 404;
  }
}

export class JobConflictError extends Error {
  constructor(message) {
    super(message);
    this.name = 'JobConflictError';
    this.statusCode = 409;
  }
}

function decodePayload(raw) {
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

export function rowToJob(row) {
  if (!row) return null;
  return {
    id: row.id,
    type: row.type,
    payload: decodePayload(row.payload),
    status: row.status,
    attempts: Number(row.attempts),
    maxAttempts: Number(row.max_attempts),
    runAt: Number(row.run_at),
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
    lastError: row.last_error ?? null,
    lockedUntil: row.locked_until === null ? null : Number(row.locked_until),
  };
}

export function rowToAttempt(row) {
  return {
    id: Number(row.id),
    jobId: row.job_id,
    attempt: Number(row.attempt),
    startedAt: Number(row.started_at),
    finishedAt: row.finished_at === null ? null : Number(row.finished_at),
    status: row.status,
    error: row.error ?? null,
    result: row.result === null ? null : decodePayload(row.result),
  };
}

export function createRepo(db, { clock = Date.now } = {}) {
  function getJobRow(id) {
    return db.prepare('SELECT * FROM jobs WHERE id = ?').get(id) ?? null;
  }

  function getJob(id) {
    return rowToJob(getJobRow(id));
  }

  function enqueue(input, now = clock()) {
    const normalized = validateEnqueue(input, { now });
    const id = randomUUID();
    const payload = JSON.stringify(normalized.payload);
    db.prepare(`
      INSERT INTO jobs
        (id, type, payload, status, attempts, max_attempts, run_at, created_at, updated_at)
      VALUES (?, ?, ?, 'pending', 0, ?, ?, ?, ?)
    `).run(
      id,
      normalized.type,
      payload,
      normalized.maxAttempts,
      normalized.runAt,
      now,
      now,
    );
    return getJob(id);
  }

  function listJobs({ status, limit } = {}) {
    const query = validateListQuery({ status, limit });
    const rows = query.status
      ? db.prepare(`
          SELECT * FROM jobs WHERE status = ?
          ORDER BY updated_at DESC, created_at DESC LIMIT ?
        `).all(query.status, query.limit)
      : db.prepare(`
          SELECT * FROM jobs
          ORDER BY updated_at DESC, created_at DESC LIMIT ?
        `).all(query.limit);
    return rows.map(rowToJob);
  }

  function getAttempts(jobId) {
    return db.prepare('SELECT * FROM job_attempts WHERE job_id = ? ORDER BY id ASC')
      .all(jobId)
      .map(rowToAttempt);
  }

  function getJobDetail(id) {
    const job = getJob(id);
    if (!job) throw new JobNotFoundError(id);
    return { job, attempts: getAttempts(id) };
  }

  function getStats(now = clock()) {
    const counts = Object.fromEntries(
      db.prepare('SELECT status, COUNT(*) AS count FROM jobs GROUP BY status')
        .all()
        .map((row) => [row.status, Number(row.count)]),
    );
    const due = Number(db.prepare(`
      SELECT COUNT(*) AS count FROM jobs WHERE status = 'pending' AND run_at <= ?
    `).get(now).count);
    const expiredLeases = Number(db.prepare(`
      SELECT COUNT(*) AS count FROM jobs
      WHERE status = 'running' AND locked_until IS NOT NULL AND locked_until <= ?
    `).get(now).count);
    const deadLetters = Number(
      db.prepare('SELECT COUNT(*) AS count FROM dead_letters').get().count,
    );
    const attempts = Number(
      db.prepare('SELECT COUNT(*) AS count FROM job_attempts').get().count,
    );
    const total = Object.values(counts).reduce((sum, count) => sum + count, 0);
    return {
      total,
      pending: counts.pending ?? 0,
      running: counts.running ?? 0,
      completed: counts.completed ?? 0,
      dead: counts.dead ?? 0,
      failed: counts.failed ?? 0,
      due,
      expiredLeases,
      deadLetters,
      attempts,
      generatedAt: now,
    };
  }

  /**
   * Atomically claim the oldest due pending job or expired running lease.
   * Incrementing attempts and creating the attempt audit row happen together.
   */
  function claimDueJob(now = clock(), leaseMs = 30_000) {
    db.exec('BEGIN IMMEDIATE');
    try {
      const row = db.prepare(`
        SELECT * FROM jobs
        WHERE (status = 'pending' AND run_at <= ?)
           OR (status = 'running' AND locked_until IS NOT NULL AND locked_until <= ?)
        ORDER BY run_at ASC, created_at ASC
        LIMIT 1
      `).get(now, now);

      if (!row) {
        db.exec('COMMIT');
        return null;
      }

      const next = claimJob(rowToJob(row), now, leaseMs);
      db.prepare(`
        UPDATE jobs
        SET status = 'running', attempts = ?, updated_at = ?, locked_until = ?
        WHERE id = ?
      `).run(next.attempts, now, next.lockedUntil, next.id);

      const info = db.prepare(`
        INSERT INTO job_attempts (job_id, attempt, started_at, status)
        VALUES (?, ?, ?, 'running')
      `).run(next.id, next.attempts, now);
      db.exec('COMMIT');

      return {
        job: rowToJob(getJobRow(next.id)),
        attemptId: Number(info.lastInsertRowid),
      };
    } catch (error) {
      try {
        db.exec('ROLLBACK');
      } catch {
        // The transaction may already be closed by SQLite.
      }
      throw error;
    }
  }

  function completeJob(id, attemptId, result, now = clock()) {
    db.exec('BEGIN IMMEDIATE');
    try {
      db.prepare(`
        UPDATE jobs
        SET status = 'completed', last_error = NULL, locked_until = NULL, updated_at = ?
        WHERE id = ?
      `).run(now, id);
      db.prepare(`
        UPDATE job_attempts
        SET finished_at = ?, status = 'success', result = ?, error = NULL
        WHERE id = ? AND job_id = ?
      `).run(now, JSON.stringify(result ?? null), attemptId, id);
      db.exec('COMMIT');
      return getJob(id);
    } catch (error) {
      try {
        db.exec('ROLLBACK');
      } catch {
        // Ignore rollback failures.
      }
      throw error;
    }
  }

  function failJob(id, attemptId, outcome, now = clock()) {
    db.exec('BEGIN IMMEDIATE');
    try {
      db.prepare(`
        UPDATE jobs
        SET status = ?, run_at = ?, last_error = ?, locked_until = NULL, updated_at = ?
        WHERE id = ?
      `).run(outcome.status, outcome.runAt, outcome.lastError, now, id);
      db.prepare(`
        UPDATE job_attempts
        SET finished_at = ?, status = 'failure', error = ?
        WHERE id = ? AND job_id = ?
      `).run(now, outcome.lastError, attemptId, id);

      if (outcome.status === 'dead') {
        const row = getJobRow(id);
        db.prepare(`
          INSERT INTO dead_letters
            (job_id, type, payload, attempts, last_error, dead_lettered_at)
          VALUES (?, ?, ?, ?, ?, ?)
          ON CONFLICT(job_id) DO UPDATE SET
            attempts = excluded.attempts,
            last_error = excluded.last_error,
            dead_lettered_at = excluded.dead_lettered_at
        `).run(
          row.id,
          row.type,
          row.payload,
          Number(row.attempts),
          outcome.lastError,
          now,
        );
      }
      db.exec('COMMIT');
      return getJob(id);
    } catch (error) {
      try {
        db.exec('ROLLBACK');
      } catch {
        // Ignore rollback failures.
      }
      throw error;
    }
  }

  function retryJob(id, now = clock()) {
    const row = getJobRow(id);
    if (!row) throw new JobNotFoundError(id);
    if (!['dead', 'failed'].includes(row.status)) {
      throw new JobConflictError(
        `job ${id} is ${row.status}; only dead or failed jobs can be retried`,
      );
    }
    db.prepare(`
      UPDATE jobs
      SET status = 'pending', attempts = 0, run_at = ?, last_error = NULL,
          locked_until = NULL, updated_at = ?
      WHERE id = ?
    `).run(now, now, id);
    return getJob(id);
  }

  function close() {
    db.close();
  }

  return {
    enqueue,
    getJob,
    getJobDetail,
    getAttempts,
    listJobs,
    getStats,
    claimDueJob,
    completeJob,
    failJob,
    retryJob,
    close,
    raw: db,
  };
}
