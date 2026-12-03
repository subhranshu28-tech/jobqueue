/** Pure validation, backoff, state-transition, and lease helpers. */

export const STATUSES = ['pending', 'running', 'completed', 'dead', 'failed'];

export class ValidationError extends Error {
  constructor(message, field) {
    super(message);
    this.name = 'ValidationError';
    this.field = field;
  }
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function normalizeRunAt(value, now) {
  if (value === undefined || value === null) return now;
  if (typeof value === 'number' && Number.isInteger(value) && value >= 0) return value;
  if (typeof value === 'string') {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  throw new ValidationError('runAt must be epoch milliseconds or an ISO date string', 'runAt');
}

/**
 * Validate and normalize an enqueue request.
 * @returns {{type: string, payload: unknown, runAt: number, maxAttempts: number}}
 */
export function validateEnqueue(input, { now = Date.now() } = {}) {
  if (!isPlainObject(input)) {
    throw new ValidationError('body must be a JSON object', 'body');
  }

  const type = input.type;
  if (typeof type !== 'string' || !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$/.test(type)) {
    throw new ValidationError(
      'type must be 1-64 chars: letters, numbers, dot, underscore, colon, or dash',
      'type',
    );
  }

  const payload = input.payload === undefined ? {} : input.payload;
  try {
    if (JSON.stringify(payload) === undefined) {
      throw new TypeError('payload is not representable as JSON');
    }
  } catch {
    throw new ValidationError('payload must be JSON-serializable', 'payload');
  }

  const maxAttempts = input.maxAttempts === undefined ? 3 : input.maxAttempts;
  if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 100) {
    throw new ValidationError('maxAttempts must be an integer from 1 to 100', 'maxAttempts');
  }

  return {
    type,
    payload,
    runAt: normalizeRunAt(input.runAt, now),
    maxAttempts,
  };
}

export function validateListQuery({ status, limit } = {}) {
  if (status !== undefined && status !== null && status !== '' && !STATUSES.includes(status)) {
    throw new ValidationError(`status must be one of: ${STATUSES.join(', ')}`, 'status');
  }
  const normalizedLimit = limit === undefined || limit === null ? 50 : Number(limit);
  if (!Number.isInteger(normalizedLimit) || normalizedLimit < 1 || normalizedLimit > 200) {
    throw new ValidationError('limit must be an integer from 1 to 200', 'limit');
  }
  return {
    status: status === undefined || status === null || status === '' ? null : status,
    limit: normalizedLimit,
  };
}

/** Deterministic exponential backoff: attempt 1 uses baseDelayMs, no jitter. */
export function computeBackoff(
  attempt,
  { baseDelayMs = 1000, maxDelayMs = 60_000 } = {},
) {
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new ValidationError('attempt must be a positive integer', 'attempt');
  }
  if (!Number.isFinite(baseDelayMs) || baseDelayMs < 1) {
    throw new ValidationError('baseDelayMs must be >= 1', 'baseDelayMs');
  }
  if (!Number.isFinite(maxDelayMs) || maxDelayMs < 1) {
    throw new ValidationError('maxDelayMs must be >= 1', 'maxDelayMs');
  }
  return Math.min(maxDelayMs, baseDelayMs * 2 ** (attempt - 1));
}

/** Claim a due or lease-expired job by producing its next running state. */
export function claimJob(job, now, leaseMs = 30_000) {
  if (!Number.isInteger(leaseMs) || leaseMs < 1) {
    throw new ValidationError('leaseMs must be a positive integer', 'leaseMs');
  }
  return {
    ...job,
    status: 'running',
    attempts: job.attempts + 1,
    lockedUntil: now + leaseMs,
    updatedAt: now,
  };
}

export function isDue(job, now) {
  return job.status === 'pending' && job.runAt <= now;
}

export function isLeaseExpired(job, now) {
  return job.status === 'running'
    && Number.isFinite(job.lockedUntil)
    && job.lockedUntil <= now;
}

export function pickClaimable(jobs, now) {
  return jobs
    .filter((job) => isDue(job, now) || isLeaseExpired(job, now))
    .sort((a, b) => a.runAt - b.runAt || a.createdAt - b.createdAt)[0] ?? null;
}

/** Apply a handler failure. `job.attempts` already includes the failed attempt. */
export function applyFailure(
  job,
  { now, baseDelayMs = 1000, maxDelayMs = 60_000, error = 'handler failed' },
) {
  const maxAttempts = job.maxAttempts ?? job.max_attempts;
  const dead = job.attempts >= maxAttempts;
  return {
    status: dead ? 'dead' : 'pending',
    runAt: dead ? now : now + computeBackoff(job.attempts, { baseDelayMs, maxDelayMs }),
    lastError: error,
    updatedAt: now,
  };
}

/** Apply a handler success. */
export function applySuccess(now) {
  return { status: 'completed', lastError: null, lockedUntil: null, updatedAt: now };
}
