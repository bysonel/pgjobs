#!/usr/bin/env node
import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { parseArgs } from 'node:util';
import pg from 'pg';
import { STATES, createQueue, work } from '../src/index.js';

const USAGE = `usage:
  pgjobs migrate
  pgjobs enqueue <queue> [--payload <json>] [--dedupe <key>] [--lock <key>]
  pgjobs work <queue> [--once] [--timeout <seconds>] [--stale <seconds>] -- <program> [args...]
  pgjobs list <queue> [--state <state>] [--limit <n>]
  pgjobs show <job id>
  pgjobs history <job id>
  pgjobs retry <job id> [--if-state failed|interrupted] [--if-attempt <n>] [--actor <name> --reason <text>]
  pgjobs abandon <job id> [--if-attempt <n>] [--actor <name> --reason <text>]
  pgjobs cancel <job id> [--if-attempt <n>] [--actor <name> --reason <text>]
  pgjobs resolve <job id> --if-attempt <n> --actor <name> --reason <text>
  pgjobs prune <queue> --days <n>

The database comes from DATABASE_URL.`;

function fail(message) {
  console.error(message);
  process.exit(2);
}

const [command, ...rest] = process.argv.slice(2);
if (command === '--help' || command === '-h') {
  console.log(USAGE);
  process.exit(0);
}
if (!command) fail(USAGE);
if (!process.env.DATABASE_URL) fail('Set DATABASE_URL to a PostgreSQL connection string.');
if (command === 'migrate' && rest.length) fail(USAGE);
function jobId(args) {
  if (args.length !== 1 || !/^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(args[0])) {
    fail(command + ' requires one job UUID');
  }
  return args[0];
}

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
    let payload;
    try {
      payload = JSON.parse(values.payload);
    } catch {
      fail('--payload must be valid JSON');
    }
    const result = await queue.enqueue(positionals[0], payload, {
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
      options: { once: { type: 'boolean' }, timeout: { type: 'string', default: '600' }, stale: { type: 'string', default: '30' } },
    });
    if (positionals.length !== 1) fail(USAGE);
    const timeout = Number(values.timeout);
    const stale = Number(values.stale);
    if (!Number.isInteger(timeout) || timeout < 1 || timeout > 2147483 ||
        !Number.isInteger(stale) || stale < 3 || stale > 2147483) {
      fail('Use whole seconds from 1 to 2147483 for --timeout and 3 to 2147483 for --stale');
    }
    const [program, ...args] = rest.slice(split + 1);
    const stop = new AbortController();
    for (const name of ['SIGINT', 'SIGTERM']) process.once(name, () => stop.abort());
    await work(queue, positionals[0], {
      workerId: `${hostname()}:${process.pid}:${randomUUID().slice(0, 8)}`,
      command: program,
      args,
      signal: stop.signal,
      once: values.once,
      timeoutMs: timeout * 1000,
      staleMs: stale * 1000,
      heartbeatMs: Math.floor((stale * 1000) / 3),
      onJob: (job, outcome) => {
        console.log(JSON.stringify({ job: job.id, attempt: job.attempt, outcome }));
        if (values.once && outcome?.exitCode !== 0) status = 1;
      },
    });
  } else if (command === 'list') {
    const { values, positionals } = parseArgs({
      args: rest,
      allowPositionals: true,
      options: { state: { type: 'string' }, limit: { type: 'string', default: '50' } },
    });
    if (positionals.length !== 1) fail(USAGE);
    const limit = Number(values.limit);
    if (!Number.isInteger(limit) || limit < 1 || limit > 1000) fail('--limit must be a whole number from 1 to 1000');
    if (values.state !== undefined && !STATES.includes(values.state)) fail(`--state must be one of ${STATES.join(', ')}`);
    for (const job of await queue.list(positionals[0], { state: values.state, limit })) {
      const { payload, ...summary } = job;
      console.log(JSON.stringify(summary));
    }
  } else if (command === 'prune') {
    const { values, positionals } = parseArgs({ args: rest, allowPositionals: true, options: { days: { type: 'string' } } });
    const days = Number(values.days);
    if (positionals.length !== 1 || values.days === undefined) fail(USAGE);
    if (!/^\d+$/.test(values.days) || !Number.isSafeInteger(days * 86_400_000)) fail('--days must be a nonnegative integer representable in milliseconds');
    console.log(JSON.stringify({ deleted: await queue.prune(positionals[0], days * 86_400_000) }));
  } else if (command === 'show') {
    const job = await queue.get(jobId(rest));
    if (!job) status = 1;
    else console.log(JSON.stringify({ ...job, events: await queue.events(job.id) }, null, 2));
  } else if (command === 'history') {
    const entries = await queue.history(jobId(rest));
    if (!entries.length) status = 1;
    for (const entry of entries) console.log(JSON.stringify(entry));
  } else if (['retry', 'abandon', 'cancel', 'resolve'].includes(command)) {
    const { values, positionals, tokens } = parseArgs({
      args: rest, allowPositionals: true, tokens: true,
      options: {
        actor: { type: 'string' }, reason: { type: 'string' }, 'if-attempt': { type: 'string' },
        ...(command === 'retry' ? { 'if-state': { type: 'string' } } : {}),
      },
    });
    if (tokens.filter(t => t.kind === 'option').length !== Object.keys(values).length) {
      fail('Use each option only once');
    }
    const attempt = values['if-attempt'];
    if (attempt !== undefined && !/^\d+$/.test(attempt)) fail('--if-attempt must be a nonnegative integer');
    const changed = await queue[command](jobId(positionals), {
      actor: values.actor, reason: values.reason, ifState: values['if-state'],
      ifAttempt: attempt === undefined ? undefined : Number(attempt),
    });
    console.log(JSON.stringify({ changed }));
    if (!changed) status = 1;
  } else {
    fail(USAGE);
  }
} catch (error) {
  const usage = error.code?.startsWith('ERR_PARSE_ARGS_') ||
    (error instanceof TypeError && /^((queue|workerId|lockKey|dedupeKey|actor|reason|ifState|ifAttempt) must|resolve requires)/.test(error.message));
  console.error(usage ? error.message : 'pgjobs: ' + (error.code ?? 'operation failed'));
  status = usage ? 2 : 1;
} finally {
  await pool.end();
}
process.exit(status);
