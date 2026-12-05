#!/usr/bin/env node
import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { parseArgs } from 'node:util';
import pg from 'pg';
import { createQueue, work } from '../src/index.js';

const USAGE = `usage:
  pgjobs migrate
  pgjobs enqueue <queue> [--payload <json>] [--dedupe <key>] [--lock <key>]
  pgjobs work <queue> [--timeout <seconds>] [--stale <seconds>] -- <program> [args...]
  pgjobs show <job id>
  pgjobs retry <job id>
  pgjobs abandon <job id>

The database comes from DATABASE_URL.`;

function fail(message) {
  console.error(message);
  process.exit(2);
}

const [command, ...rest] = process.argv.slice(2);
if (!command || command === '--help' || !process.env.DATABASE_URL) fail(USAGE);

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 4 });
const queue = createQueue(pool);
let status = 0;

try {
  if (command === 'migrate') {
    await queue.migrate();
  } else if (command === 'enqueue') {
    const { values, positionals } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: { payload: { type: 'string', default: 'null' }, dedupe: { type: 'string' }, lock: { type: 'string' } },
    });
    if (positionals.length !== 1) fail(USAGE);
    const result = await queue.enqueue(positionals[0], JSON.parse(values.payload), {
      dedupeKey: values.dedupe,
      lockKey: values.lock,
    });
    console.log(JSON.stringify(result));
  } else if (command === 'work') {
    const split = rest.indexOf('--');
    if (split < 1 || split === rest.length - 1) fail(USAGE);
    const { values, positionals } = parseArgs({
      args: rest.slice(0, split),
      allowPositionals: true,
      options: { timeout: { type: 'string', default: '600' }, stale: { type: 'string', default: '30' } },
    });
    if (positionals.length !== 1) fail(USAGE);
    const timeout = Number(values.timeout);
    const stale = Number(values.stale);
    if (!Number.isInteger(timeout) || timeout < 1 || !Number.isInteger(stale) || stale < 3) {
      fail('--timeout must be a whole number of seconds from 1, and --stale from 3');
    }
    const [program, ...args] = rest.slice(split + 1);
    const stop = new AbortController();
    for (const name of ['SIGINT', 'SIGTERM']) process.once(name, () => stop.abort());
    await work(queue, positionals[0], {
      workerId: `${hostname()}:${process.pid}:${randomUUID().slice(0, 8)}`,
      command: program,
      args,
      signal: stop.signal,
      timeoutMs: timeout * 1000,
      staleMs: stale * 1000,
      heartbeatMs: Math.floor((stale * 1000) / 3),
      onJob: (job, outcome) => console.log(JSON.stringify({ job: job.id, attempt: job.attempt, outcome })),
    });
  } else if (command === 'show') {
    const job = await queue.get(rest[0]);
    if (!job) status = 1;
    else console.log(JSON.stringify({ ...job, events: await queue.events(job.id) }, null, 2));
  } else if (command === 'retry' || command === 'abandon') {
    const changed = await queue[command](rest[0]);
    console.log(JSON.stringify({ changed }));
    if (!changed) status = 1;
  } else {
    fail(USAGE);
  }
} finally {
  await pool.end();
}
process.exit(status);
