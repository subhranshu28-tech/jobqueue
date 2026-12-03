import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { defaultDbPath, openDatabase } from './db.js';
import { ValidationError, validateListQuery } from './logic.js';
import { createRepo } from './repo.js';

const DEFAULT_INDEX = fileURLToPath(new URL('../public/index.html', import.meta.url));
const MAX_BODY_BYTES = 1_000_000;

class HttpError extends Error {
  constructor(statusCode, message, headers = {}) {
    super(message);
    this.name = 'HttpError';
    this.statusCode = statusCode;
    this.headers = headers;
  }
}

function sendJson(res, statusCode, body, headers = {}) {
  const data = JSON.stringify(body);
  res.writeHead(statusCode, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(data),
    'cache-control': 'no-store',
    ...headers,
  });
  res.end(data);
}

function sendHtml(res, html) {
  res.writeHead(200, {
    'content-type': 'text/html; charset=utf-8',
    'content-length': Buffer.byteLength(html),
    'cache-control': 'no-store',
  });
  res.end(html);
}

function readJson(req) {
  return new Promise((resolveBody, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new HttpError(413, 'request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolveBody({});
      try {
        return resolveBody(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch {
        return reject(new HttpError(400, 'request body must be valid JSON'));
      }
    });
    req.on('error', reject);
  });
}

function methodNotAllowed(res, allow) {
  sendJson(res, 405, { error: 'method not allowed' }, { allow });
}

function decodeId(encoded) {
  try {
    return decodeURIComponent(encoded);
  } catch {
    throw new HttpError(400, 'invalid job id encoding');
  }
}

export function createApp({ repo, publicDir = null }) {
  let indexHtml;
  try {
    indexHtml = readFileSync(publicDir ? resolve(publicDir, 'index.html') : DEFAULT_INDEX, 'utf8');
  } catch {
    indexHtml = '<!doctype html><title>jobqueue</title><h1>jobqueue</h1>'
      + '<p>Monitoring page unavailable; API is still running.</p>';
  }

  return async function app(req, res) {
    try {
      const url = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`);
      const path = url.pathname;

      if (path === '/') {
        if (req.method !== 'GET') return methodNotAllowed(res, 'GET');
        return sendHtml(res, indexHtml);
      }

      if (path === '/api/health') {
        if (req.method !== 'GET') return methodNotAllowed(res, 'GET');
        repo.raw.prepare('SELECT 1 AS ok').get();
        return sendJson(res, 200, { ok: true, service: 'jobqueue', now: Date.now() });
      }

      if (path === '/api/stats') {
        if (req.method !== 'GET') return methodNotAllowed(res, 'GET');
        return sendJson(res, 200, repo.getStats());
      }

      if (path === '/api/jobs') {
        if (req.method === 'GET') {
          const status = url.searchParams.get('status');
          const rawLimit = url.searchParams.get('limit');
          const limit = rawLimit === null ? undefined : Number(rawLimit);
          const query = validateListQuery({ status, limit });
          const jobs = repo.listJobs(query);
          return sendJson(res, 200, {
            jobs,
            count: jobs.length,
            status: query.status,
            limit: query.limit,
          });
        }
        if (req.method === 'POST') {
          const body = await readJson(req);
          const job = repo.enqueue(body);
          return sendJson(res, 201, { job });
        }
        return methodNotAllowed(res, 'GET, POST');
      }

      const retryMatch = path.match(/^\/api\/jobs\/([^/]+)\/retry$/);
      if (retryMatch) {
        if (req.method !== 'POST') return methodNotAllowed(res, 'POST');
        const job = repo.retryJob(decodeId(retryMatch[1]));
        return sendJson(res, 200, { job });
      }

      const jobMatch = path.match(/^\/api\/jobs\/([^/]+)$/);
      if (jobMatch) {
        if (req.method !== 'GET') return methodNotAllowed(res, 'GET');
        return sendJson(res, 200, repo.getJobDetail(decodeId(jobMatch[1])));
      }

      return sendJson(res, 404, { error: 'not found' });
    } catch (error) {
      if (error instanceof ValidationError) {
        return sendJson(res, 400, { error: error.message, field: error.field });
      }
      if (error instanceof HttpError) {
        return sendJson(res, error.statusCode, { error: error.message }, error.headers);
      }
      if (error?.statusCode) {
        return sendJson(res, error.statusCode, { error: error.message });
      }
      console.error('[server] unhandled error:', error);
      return sendJson(res, 500, { error: 'internal server error' });
    }
  };
}

export function startServer({
  repo,
  port = process.env.PORT === undefined ? 4000 : Number(process.env.PORT),
  host = process.env.HOST || '127.0.0.1',
  publicDir = null,
}) {
  const app = createApp({ repo, publicDir });
  const server = createServer((req, res) => {
    void app(req, res);
  });
  return new Promise((resolveServer, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => {
      server.removeListener('error', reject);
      resolveServer(server);
    });
  });
}

async function main() {
  const dbPath = defaultDbPath();
  const db = openDatabase(dbPath);
  const repo = createRepo(db);
  const server = await startServer({ repo });
  const address = server.address();
  const displayHost = address.address === '::' ? 'localhost' : address.address;
  console.log(`[server] listening on http://${displayHost}:${address.port}`);
  console.log(`[server] database ${dbPath}`);

  let closing = false;
  function shutdown(signal) {
    if (closing) return;
    closing = true;
    console.log(`[server] ${signal} received; closing`);
    server.close(() => {
      repo.close();
      console.log('[server] stopped cleanly');
      process.exit(0);
    });
    setTimeout(() => {
      server.closeAllConnections?.();
    }, 2000).unref();
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

const isMain = process.argv[1]
  && resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isMain) {
  main().catch((error) => {
    console.error('[server] fatal:', error);
    process.exit(1);
  });
}
