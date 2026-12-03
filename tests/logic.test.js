import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ValidationError,
  applyFailure,
  applySuccess,
  claimJob,
  computeBackoff,
  isDue,
  isLeaseExpired,
  pickClaimable,
  validateEnqueue,
  validateListQuery,
} from '../src/logic.js';

test('computeBackoff is deterministic exponential with a cap', () => {
  const options = { baseDelayMs: 100, maxDelayMs: 250 };
  assert.equal(computeBackoff(1, options), 100);
  assert.equal(computeBackoff(2, options), 200);
  assert.equal(computeBackoff(3, options), 250);
  assert.equal(computeBackoff(10, options), 250);
  assert.throws(() => computeBackoff(0), ValidationError);
  assert.throws(() => computeBackoff(1, { baseDelayMs: 0 }), ValidationError);
});

test('validateEnqueue applies defaults and normalizes runAt', () => {
  const now = 1_700_000_000_000;
  assert.deepEqual(validateEnqueue({ type: 'echo' }, { now }), {
    type: 'echo',
    payload: {},
    runAt: now,
    maxAttempts: 3,
  });

  const iso = new Date(now + 5000).toISOString();
  assert.equal(validateEnqueue({ type: 'echo', runAt: iso }, { now }).runAt, now + 5000);
  assert.equal(validateEnqueue({ type: 'echo', runAt: now + 10 }, { now }).runAt, now + 10);
});

test('validateEnqueue rejects bad types, attempts, and payloads', () => {
  assert.throws(() => validateEnqueue({ type: '' }), ValidationError);
  assert.throws(() => validateEnqueue({ type: 'bad type' }), ValidationError);
  assert.throws(() => validateEnqueue({ type: 'echo', maxAttempts: 0 }), ValidationError);
  assert.throws(() => validateEnqueue({ type: 'echo', maxAttempts: 101 }), ValidationError);
  assert.throws(() => validateEnqueue({ type: 'echo', runAt: 'not-a-date' }), ValidationError);
  const cyclic = {};
  cyclic.self = cyclic;
  assert.throws(() => validateEnqueue({ type: 'echo', payload: cyclic }), ValidationError);
  assert.throws(() => validateEnqueue(null), ValidationError);
});

test('validateListQuery defaults and rejects out-of-range limits', () => {
  assert.deepEqual(validateListQuery({}), { status: null, limit: 50 });
  assert.deepEqual(validateListQuery({ status: 'dead', limit: '7' }), {
    status: 'dead',
    limit: 7,
  });
  assert.throws(() => validateListQuery({ status: 'unknown' }), ValidationError);
  assert.throws(() => validateListQuery({ limit: 0 }), ValidationError);
  assert.throws(() => validateListQuery({ limit: 201 }), ValidationError);
});

test('applyFailure retries with backoff and then dead-letters', () => {
  const now = 1000;
  const retrying = applyFailure(
    { attempts: 1, maxAttempts: 3 },
    { now, baseDelayMs: 50, maxDelayMs: 100, error: 'boom' },
  );
  assert.deepEqual(retrying, {
    status: 'pending',
    runAt: 1050,
    lastError: 'boom',
    updatedAt: now,
  });

  const dead = applyFailure(
    { attempts: 3, maxAttempts: 3 },
    { now, baseDelayMs: 50, maxDelayMs: 100, error: 'still boom' },
  );
  assert.equal(dead.status, 'dead');
  assert.equal(dead.runAt, now);

  assert.deepEqual(applySuccess(now), {
    status: 'completed',
    lastError: null,
    lockedUntil: null,
    updatedAt: now,
  });
});

test('claimJob, due checks, and lease expiry are pure transitions', () => {
  const base = {
    id: 'j1',
    type: 'echo',
    payload: {},
    status: 'pending',
    attempts: 0,
    maxAttempts: 3,
    runAt: 100,
    createdAt: 50,
    updatedAt: 50,
    lockedUntil: null,
  };
  const claimed = claimJob(base, 200, 1000);
  assert.equal(claimed.status, 'running');
  assert.equal(claimed.attempts, 1);
  assert.equal(claimed.lockedUntil, 1200);
  assert.equal(base.attempts, 0);

  assert.equal(isDue(base, 100), true);
  assert.equal(isDue(base, 99), false);
  assert.equal(isLeaseExpired(claimed, 1199), false);
  assert.equal(isLeaseExpired(claimed, 1200), true);

  const earliest = pickClaimable([
    { ...base, id: 'later', runAt: 150 },
    { ...base, id: 'first', runAt: 10 },
  ], 200);
  assert.equal(earliest.id, 'first');
  assert.equal(pickClaimable([{ ...base, runAt: 1000 }], 200), null);
});
