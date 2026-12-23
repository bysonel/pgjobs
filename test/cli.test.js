import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { after, beforeEach, test } from 'node:test';
import { DATABASE_URL, freshQueue } from './helpers.js';

const { pool, queue, close } = await freshQueue();
beforeEach(() => pool.query('truncate pgjobs_jobs cascade'));
after(close);

function cli(args, url = DATABASE_URL) {
  const child = spawn('./bin/pgjobs.js', args, { env: { PATH: process.env.PATH, DATABASE_URL: url } });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', data => { stdout += data; });
  child.stderr.on('data', data => { stderr += data; });
  const done = once(child, 'close').then(([code, signal]) => ({ code, signal, stdout, stderr }));
  return { child, done };
}

async function run(args, expected = 0, url) {
  const result = await cli(args, url).done;
  assert.equal(result.code, expected, JSON.stringify(result));
  return result;
}

async function until(condition) {
  for (let i = 0; i < 200; i++) {
    if (await condition()) return;
    await sleep(25);
  }
  assert.fail('Timed out waiting for worker');
}

test('help needs no database and usage errors never print a stack trace', async () => {
  assert.match((await run(['--help'], 0, '')).stdout, /pgjobs enqueue/);
  assert.match((await run(['migrate'], 2, '')).stderr, /DATABASE_URL/);
  for (const args of [
    ['enqueue', 'q', '--payload', '{'], ['list', 'q', '--bad'], ['cancel'], ['show', 'xyz'],
    ['migrate', 'unexpected'], ['prune', 'q', '--days', ''], ['list', 'q', '--limit', '0'],
    ['work', 'q', '--timeout', '2147484', '--', 'cat'], ['work', 'q', '--stale', '2', '--', 'cat'],
  ]) {
    const { stderr } = await run(args, 2);
    assert.ok(stderr.length > 0);
    assert.doesNotMatch(stderr, /\n\s+at /);
  }
});

test('migrate twice, enqueue, list, cancel, retry, show and prune', async () => {
  await run(['migrate']);
  await run(['migrate']);
  const args = ['enqueue', 'q', '--payload', '{"n":2}', '--dedupe', 'one'];
  const { id, created } = JSON.parse((await run(args)).stdout);
  assert.ok(created);
  assert.deepEqual(JSON.parse((await run(args)).stdout), { id, created: false });
  const summary = JSON.parse((await run(['list', 'q'])).stdout);
  assert.equal(summary.id, id);
  assert.ok(!('payload' in summary));
  await run(['cancel', id, 'extra'], 2);
  await run(['cancel', id]);
  await run(['cancel', id], 1);
  await run(['retry', id]);
  assert.deepEqual(JSON.parse((await run(['show', id])).stdout).payload, { n: 2 });
  await run(['cancel', id]);
  assert.equal(JSON.parse((await run(['prune', 'q', '--days', '0'])).stdout).deleted, 1);
  await run(['show', id], 1);
});

test('SIGTERM during a blocked reap leaves the next job queued', { timeout: 12000 }, async () => {
  const { id } = await queue.enqueue('q', 'never run');
  const locker = await pool.connect();
  let proc;
  try {
    await locker.query('begin');
    await locker.query('lock table pgjobs_jobs in access exclusive mode');
    proc = cli(['work', 'q', '--', 'cat']);
    await until(async () => (await pool.query(
      "select 1 from pg_stat_activity where $1 = any(pg_blocking_pids(pid)) and query like '%update pgjobs_jobs%'", [locker.processID],
    )).rowCount > 0);
    proc.child.kill('SIGTERM');
    await sleep(150);
    await locker.query('rollback');
    const result = await proc.done;
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stdout, '');
    const row = await queue.get(id);
    assert.equal(row.state, 'queued');
    assert.equal(row.attempts, 0);
  } finally {
    proc?.child.kill('SIGKILL');
    await locker.query('rollback');
    locker.release();
  }
});

test('SIGTERM lets the running program finish but leaves the next job queued', { timeout: 12000 }, async () => {
  const first = await queue.enqueue('q', 1);
  const next = await queue.enqueue('q', 2);
  const proc = cli(['work', 'q', '--', process.execPath, '-e',
    'console.log("started"); setTimeout(() => console.log("done"), 600)']);
  try {
    await until(async () => (await queue.events(first.id)).length > 0);
    proc.child.kill('SIGTERM');
    assert.equal((await proc.done).code, 0);
    assert.equal((await queue.get(first.id)).state, 'succeeded');
    assert.deepEqual((await queue.events(first.id)).map(e => e.line), ['started', 'done']);
    assert.equal((await queue.get(next.id)).state, 'queued');
  } finally {
    proc.child.kill('SIGKILL');
  }
});

test('--once runs at most one job and exits when the queue is empty', { timeout: 10000 }, async () => {
  const args = ['work', 'q', '--once', '--', 'cat'];
  assert.equal((await run(args)).stdout, '');
  const first = await queue.enqueue('q', { a: 1 });
  const second = await queue.enqueue('q', 2);
  const result = JSON.parse((await run(args)).stdout);
  assert.equal(result.job, first.id);
  assert.equal(result.outcome.exitCode, 0);
  assert.equal((await queue.get(second.id)).state, 'queued');
  assert.deepEqual((await queue.events(first.id)).map(e => e.line), ['{"a":1}']);
  assert.equal((await run(['work', 'q', '--once', '--', 'false'], 1)).code, 1);
  assert.equal((await queue.get(second.id)).state, 'failed');
});

test('operator decisions validate inputs and record only accepted changes', async () => {
  const { id } = await queue.enqueue('q', 'hidden');
  await queue.claim('q', 'worker');
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '1 hour' where id = $1", [id]);
  await queue.reap('q', 30000);
  const by = ['--actor', 'ops', '--reason', 'Verified on target'];
  for (const args of [
    [], by, ['--if-attempt', '1'], ['--if-attempt', '0', ...by], ['--if-attempt', '1', ...by, '--actor', 'other'],
    ...['', '-1', '0.1', '1e1', '2147483648'].map(n => ['--if-attempt', n, ...by]),
  ]) await run(['resolve', id, ...args], 2);
  for (const reason of ['', ' ', 'one\ntwo', 'a'.repeat(501)]) {
    await run(['abandon', id, '--actor', 'ops', '--reason', reason], 2);
  }
  await run(['retry', id, '--actor', 'ops'], 2);
  await run(['resolve', id, '--if-attempt', '2', ...by], 1);
  assert.equal((await queue.get(id)).state, 'interrupted');
  await run(['resolve', id, '--if-attempt', '1', ...by]);
  await run(['abandon', id], 1);
  const log = (await run(['history', id])).stdout.trim().split('\n').map(line => JSON.parse(line));
  assert.deepEqual(log.map(e => e.action), ['enqueue', 'claim', 'interrupt', 'resolve']);
  assert.equal(log.at(-1).actor, 'ops');
  assert.equal(log.at(-1).reason, 'Verified on target');
  assert.ok(log.every(e => !('payload' in e)));
  await run(['history', id, 'extra'], 2);
  await run(['history', '00000000-0000-0000-0000-000000000000'], 1);
});

test('a retry for an interrupted job cannot undo a later decision to abandon it', async () => {
  const { id } = await queue.enqueue('q', 'example');
  await queue.claim('q', 'worker');
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '1 hour' where id = $1", [id]);
  await queue.reap('q', 30000);
  await run(['abandon', id, '--actor', 'ops', '--reason', 'Change withdrawn', '--if-attempt', '1']);
  await run(['retry', id, '--if-state', 'running'], 2);
  await run(['retry', id, '--if-attempt', '1', '--if-state', 'interrupted'], 1);
  assert.equal((await queue.get(id)).error, 'abandoned');
  await run(['retry', id, '--if-attempt', '1', '--if-state', 'failed']);
  await run(['cancel', id, '--if-attempt', '0'], 1);
  await run(['cancel', id, '--if-attempt', '1', '--actor', 'ops', '--reason', 'Window closed']);
  const log = await queue.history(id);
  assert.deepEqual(log.slice(-3).map(e => e.action), ['abandon', 'retry', 'cancel']);
  assert.equal(log.at(-1).reason, 'Window closed');
});

test('after a worker crash, a second worker waits for confirmation before touching the same target', { timeout: 15000 }, async () => {
  const { id } = await queue.enqueue('q', 1, { lockKey: 'app' });
  const next = await queue.enqueue('q', 2, { lockKey: 'app' });
  const proc = cli(['work', 'q', '--once', '--stale', '3', '--', process.execPath, '-e',
    'console.log("applied"); setTimeout(() => {}, 1200)']);
  try {
    await until(async () => (await queue.events(id)).length === 1);
    proc.child.kill('SIGKILL');
    assert.equal((await proc.done).signal, 'SIGKILL');
    await sleep(3200);
    const once = ['work', 'q', '--once', '--stale', '3', '--', 'cat'];
    assert.equal((await run(once)).stdout, '');
    assert.equal((await queue.get(id)).state, 'interrupted');
    assert.equal((await queue.get(next.id)).state, 'queued');
    await run(['resolve', id, '--if-attempt', '1', '--actor', 'ops', '--reason', 'Checked the target']);
    assert.equal(JSON.parse((await run(once)).stdout).job, next.id);
    assert.equal((await queue.get(id)).attempts, 1);
    assert.equal((await queue.get(next.id)).state, 'succeeded');
  } finally {
    if (proc.child.exitCode === null && !proc.child.signalCode) proc.child.kill('SIGKILL');
  }
});
