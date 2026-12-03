import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { openDatabase } from '../src/db.js';
import { createRepo } from '../src/repo.js';
import { startServer } from '../src/server.js';

let tempDir;
let repo;
let server;
let base;

before(async () => {
  tempDir = mkdtempSync(join(tmpdir(), 'jobqueue-api-'));
  process.env.DB_PATH = join(tempDir, 'api.db');
  process.env.PORT = '0'; // distinct ephemeral port
  repo = createRepo(openDatabase(process.env.DB_PATH));
  server = await startServer({
    repo,
    port: Number(process.env.PORT),
    host: '127.0.0.1',
  });
  base = `http://127.0.0.1:${server.address().port}`;
});

after(async () => {
  if (server) await new Promise((resolve) => server.close(resolve));
  repo?.close();
  if (tempDir) rmSync(tempDir, { recursive: true, force: true });
});

async function json(path, options = {}) {
  const response = await fetch(`${base}${path}`, {
    headers: { 'content-type': 'application/json' },
    ...options,
  });
  return { response, body: await response.json() };
}

test('HTTP API smoke test on a temp DB and ephemeral port', async () => {
  let result = await json('/api/health');
  assert.equal(result.response.status, 200);
  assert.equal(result.body.ok, true);

  result = await json('/api/jobs', {
    method: 'POST',
    body: JSON.stringify({ type: 'echo', payload: { message: 'hello' } }),
  });
  assert.equal(result.response.status, 201);
  const job = result.body.job;
  assert.equal(job.type, 'echo');
  assert.equal(job.status, 'pending');
  assert.deepEqual(job.payload, { message: 'hello' });

  result = await json(`/api/jobs/${job.id}`);
  assert.equal(result.response.status, 200);
  assert.deepEqual(result.body.attempts, []);

  result = await json('/api/jobs?status=pending&limit=10');
  assert.equal(result.response.status, 200);
  assert.equal(result.body.count, 1);
  assert.equal(result.body.jobs[0].id, job.id);

  result = await json('/api/jobs?status=nope');
  assert.equal(result.response.status, 400);
  assert.equal(result.body.field, 'status');

  result = await json('/api/stats');
  assert.equal(result.response.status, 200);
  assert.equal(result.body.pending, 1);
  assert.equal(result.body.total, 1);

  result = await json(`/api/jobs/${job.id}/retry`, { method: 'POST' });
  assert.equal(result.response.status, 409);

  result = await json('/api/jobs', {
    method: 'POST',
    body: JSON.stringify({ type: 'bad type', payload: {} }),
  });
  assert.equal(result.response.status, 400);
  assert.equal(result.body.field, 'type');

  const page = await fetch(`${base}/`);
  assert.equal(page.status, 200);
  assert.match(await page.text(), /jobqueue/i);
});
