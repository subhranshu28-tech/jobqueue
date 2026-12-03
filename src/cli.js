#!/usr/bin/env node
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { defaultDbPath, openDatabase } from './db.js';
import { ValidationError, validateListQuery } from './logic.js';
import { createRepo } from './repo.js';
import { drainOnce } from './worker.js';

const USAGE = `Usage:
  node src/cli.js enqueue <type> [--payload JSON] [--run-at MS|ISO] [--max-attempts N]
  node src/cli.js stats
  node src/cli.js list [--status STATUS] [--limit N]
  node src/cli.js retry <job-id>
  node src/cli.js drain [--concurrency N] [--base-delay-ms N] [--max-delay-ms N]

Environment:
  DB_PATH          SQLite file (default: ./data/jobqueue.db)
  BASE_DELAY_MS    backoff base for drain (default: 1000)
  MAX_DELAY_MS     backoff cap for drain (default: 60000)
`;

class CliError extends Error {
  constructor(message, exitCode = 2) {
    super(message);
    this.name = 'CliError';
    this.exitCode = exitCode;
  }
}

function parseFlags(args) {
  const flags = { _: [] };
  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index];
    if (!arg.startsWith('--')) {
      flags._.push(arg);
      continue;
    }
    const equals = arg.indexOf('=');
    if (equals !== -1) {
      flags[arg.slice(2, equals)] = arg.slice(equals + 1);
      continue;
    }
    const key = arg.slice(2);
    const next = args[index + 1];
    if (next === undefined || next.startsWith('--')) {
      throw new CliError(`missing value for --${key}`);
    }
    flags[key] = next;
    index += 1;
  }
  return flags;
}

function envInt(name, fallback) {
  const value = Number(process.env[name]);
  return Number.isInteger(value) && value >= 1 ? value : fallback;
}

function parsePayload(raw) {
  if (raw === undefined) return {};
  try {
    return JSON.parse(raw);
  } catch (error) {
    throw new CliError(`--payload must be valid JSON: ${error.message}`);
  }
}

function parseRunAt(value) {
  return /^\d+$/.test(value) ? Number(value) : value;
}

function print(value) {
  console.log(JSON.stringify(value, null, 2));
}

async function run(argv) {
  const [command, ...rest] = argv;
  if (!command || command === 'help' || command === '--help' || command === '-h') {
    console.log(USAGE.trimEnd());
    return 0;
  }

  const flags = parseFlags(rest);
  const db = openDatabase(defaultDbPath());
  const repo = createRepo(db);
  try {
    if (command === 'enqueue') {
      const type = flags._[0];
      if (!type) throw new CliError('enqueue requires a job type');
      const rawPayload = flags.payload ?? flags._[1];
      const input = { type, payload: parsePayload(rawPayload) };
      if (flags['run-at'] !== undefined) input.runAt = parseRunAt(flags['run-at']);
      if (flags['max-attempts'] !== undefined) {
        input.maxAttempts = Number(flags['max-attempts']);
      }
      print({ job: repo.enqueue(input) });
      return 0;
    }

    if (command === 'stats') {
      print(repo.getStats());
      return 0;
    }

    if (command === 'list') {
      const query = validateListQuery({
        status: flags.status,
        limit: flags.limit === undefined ? undefined : Number(flags.limit),
      });
      const jobs = repo.listJobs(query);
      print({ jobs, count: jobs.length, status: query.status, limit: query.limit });
      return 0;
    }

    if (command === 'retry') {
      const id = flags._[0];
      if (!id) throw new CliError('retry requires a job id');
      print({ job: repo.retryJob(id) });
      return 0;
    }

    if (command === 'drain') {
      const result = await drainOnce({
        repo,
        concurrency: flags.concurrency === undefined ? 1 : Number(flags.concurrency),
        baseDelayMs: flags['base-delay-ms'] === undefined
          ? envInt('BASE_DELAY_MS', 1000)
          : Number(flags['base-delay-ms']),
        maxDelayMs: flags['max-delay-ms'] === undefined
          ? envInt('MAX_DELAY_MS', 60_000)
          : Number(flags['max-delay-ms']),
      });
      print(result);
      return 0;
    }

    throw new CliError(`unknown command ${JSON.stringify(command)}\n\n${USAGE.trimEnd()}`);
  } finally {
    repo.close();
  }
}

async function main(argv = process.argv.slice(2)) {
  try {
    return await run(argv);
  } catch (error) {
    if (error instanceof CliError) {
      console.error(`jobqueue: ${error.message}`);
      return error.exitCode;
    }
    if (error instanceof ValidationError) {
      console.error(`jobqueue: ${error.message} (${error.field})`);
      return 2;
    }
    if (error?.statusCode === 404 || error?.statusCode === 409) {
      console.error(`jobqueue: ${error.message}`);
      return 1;
    }
    console.error('jobqueue: unexpected error:', error);
    return 1;
  }
}

const isMain = process.argv[1]
  && resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isMain) {
  main().then((code) => {
    process.exitCode = code;
  });
}

export { main, parseFlags, run };
