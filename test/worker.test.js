import assert from 'node:assert/strict';
import { after, beforeEach, test } from 'node:test';
import pg from 'pg';
import { createQueue, runJob, work } from '../src/index.js';
import { DATABASE_URL, freshQueue } from './helpers.js';

const { pool, queue, close } = await freshQueue();
beforeEach(() => pool.query('truncate pgjobs_jobs cascade'));
after(close);

const node = process.execPath;
const options = (script, extra = {}) => ({
  workerId: 'w1',
  command: node,
  args: ['-e', script],
  timeoutMs: 5000,
  heartbeatMs: 100,
  ...extra,
});

async function claimed(payload, opts) {
  const { id } = await queue.enqueue('q', payload, opts);
  const job = await queue.claim('q', 'w1');
  assert.equal(job.id, id);
  return job;
}

test('gives the payload to the program and stores what it prints', async () => {
  const job = await claimed({ host: 'db-1' });
  const echo = `
    let input = '';
    process.stdin.on('data', (chunk) => (input += chunk)).on('end', () => {
      console.log(JSON.stringify({ got: JSON.parse(input), job: process.env.PGJOBS_JOB_ID, attempt: process.env.PGJOBS_ATTEMPT }));
      console.log('done');
      console.error('not stored');
    });`;
  const outcome = await runJob(queue, job, options(echo));

  assert.deepEqual(outcome, { exitCode: 0, error: null });
  const stored = await queue.get(job.id);
  assert.equal(stored.state, 'succeeded');
  const events = await queue.events(job.id);
  assert.deepEqual(events.map((e) => e.seq), [1, 2]);
  assert.deepEqual(JSON.parse(events[0].line), { got: { host: 'db-1' }, job: job.id, attempt: '1' });
  assert.equal(events[1].line, 'done');
});

test('a non-zero exit is a failure with the exit code', async () => {
  const job = await claimed(null);
  const outcome = await runJob(queue, job, options('console.log("partial"); process.exit(3)'));
  assert.deepEqual(outcome, { exitCode: 3, error: null });
  const stored = await queue.get(job.id);
  assert.deepEqual([stored.state, stored.exitCode], ['failed', 3]);
  assert.equal((await queue.events(job.id)).length, 1);
});

test('a program that runs past the timeout is killed and failed', async () => {
  const job = await claimed(null);
  const began = Date.now();
  const outcome = await runJob(queue, job, options('setTimeout(() => {}, 60000)', { timeoutMs: 300 }));
  assert.deepEqual(outcome, { exitCode: null, error: 'timeout' });
  assert.ok(Date.now() - began < 3000);
  assert.equal((await queue.get(job.id)).state, 'failed');
});

test('a timeout also stops the processes the program started', async () => {
  const job = await claimed(null);
  const began = Date.now();
  const outcome = await runJob(queue, job, { ...options(''), command: 'sh', args: ['-c', 'sleep 30; echo late'], timeoutMs: 300 });
  assert.deepEqual(outcome, { exitCode: null, error: 'timeout' });
  assert.ok(Date.now() - began < 3000, `waited ${Date.now() - began} ms for a child of the program`);
  assert.deepEqual(await queue.events(job.id), []);
});

test('a line PostgreSQL cannot store does not stop the job from being recorded', async () => {
  const job = await claimed(null);
  const outcome = await runJob(queue, job, options('console.log("a\\u0000b"); console.log("next")'));
  assert.deepEqual(outcome, { exitCode: 0, error: null });
  assert.equal((await queue.get(job.id)).state, 'succeeded');
  assert.deepEqual((await queue.events(job.id)).map((e) => e.line), ['a�b', 'next']);
});

test('a failed output write does not stop the job from being recorded', async () => {
  const job = await claimed(null);
  const broken = { ...queue, addEvent: () => Promise.reject(new Error('database went away')) };
  const outcome = await runJob(broken, job, options('console.log("lost")'));
  assert.deepEqual(outcome, { exitCode: 0, error: null });
  assert.equal((await queue.get(job.id)).state, 'succeeded');
});

test('a program that cannot be started is a failure', async () => {
  const job = await claimed(null);
  const outcome = await runJob(queue, job, { ...options(''), command: '/nonexistent/program', args: [] });
  assert.deepEqual(outcome, { exitCode: null, error: 'spawn_failed' });
  assert.equal((await queue.get(job.id)).error, 'spawn_failed');
});

test('a worker that lost the job stops the program and records nothing', async () => {
  const job = await claimed(null, { lockKey: 'env-1' });
  let ready;
  const started = new Promise(resolve => { ready = resolve; });
  const observed = { ...queue, addEvent: async () => { ready(); } };
  const running = runJob(observed, job, options('console.log("started"); setTimeout(() => {}, 60000)', { heartbeatMs: 500 }));
  await started;
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '1 hour' where id = $1", [job.id]);
  assert.deepEqual(await queue.reap('q', 1000), [job.id]);

  const began = Date.now();
  assert.equal(await running, null);
  assert.ok(Date.now() - began < 3000, 'the program was not killed');
  assert.equal((await queue.get(job.id)).state, 'interrupted');
});

test('work runs queued jobs in order until it is told to stop', async () => {
  const ids = [];
  for (const n of [1, 2, 3]) ids.push((await queue.enqueue('q', n, { lockKey: 'serial' })).id);
  const stop = new AbortController();
  const finished = [];
  await work(queue, 'q', {
    ...options('process.stdin.on("data", (d) => process.stdout.write(d))'),
    signal: stop.signal,
    pollMs: 50,
    staleMs: 1000,
    onJob: (job, outcome) => {
      finished.push([job.id, outcome.exitCode]);
      if (finished.length === 3) stop.abort();
    },
  });
  assert.deepEqual(finished, ids.map((id) => [id, 0]));
  for (const [i, id] of ids.entries()) {
    assert.equal((await queue.events(id))[0].line, String(i + 1));
  }
});

test('work refuses a stale window shorter than two heartbeats', async () => {
  await assert.rejects(work(queue, 'q', { workerId: 'w1', command: node, heartbeatMs: 1000, staleMs: 1500 }), RangeError);
});

test('a waiting worker starts a new job without waiting for the next poll', async () => {
  const stop = new AbortController();
  const started = [];
  const running = work(queue, 'q', {
    ...options('process.exit(0)'),
    signal: stop.signal,
    pollMs: 60_000,
    staleMs: 1000,
    onJob: (job) => started.push([job.id, Date.now()]),
  });
  // Let the worker find the queue empty and start waiting.
  await new Promise((resolve) => setTimeout(resolve, 300));

  const first = await queue.enqueue('q', 1, { lockKey: 'serial' });
  const second = await queue.enqueue('q', 2, { lockKey: 'serial' });
  const began = Date.now();
  while (started.length < 2 && Date.now() - began < 5000) await new Promise((resolve) => setTimeout(resolve, 20));
  stop.abort();
  await running;
  assert.deepEqual(started.map(([id]) => id), [first.id, second.id]);
  assert.ok(started[1][1] - began < 3000, 'the jobs waited for the poll interval');
});

test('a worker that cannot listen still polls', async () => {
  const stop = new AbortController();
  const deaf = { ...queue, subscribe: () => Promise.reject(new Error('no connection')) };
  const job = await queue.enqueue('q', 1);
  const done = [];
  await work(deaf, 'q', {
    ...options('process.exit(0)'),
    signal: stop.signal,
    pollMs: 50,
    staleMs: 1000,
    onJob: (claimed) => { done.push(claimed.id); stop.abort(); },
  });
  assert.deepEqual(done, [job.id]);
});

test('a worker on a pool of one connection still runs jobs', { timeout: 8000 }, async () => {
  // Waiting for a connection fails after 2 s instead of hanging the test.
  const single = new pg.Pool({ connectionString: DATABASE_URL, max: 1, connectionTimeoutMillis: 2000 });
  after(() => single.end());
  const small = createQueue(single);
  const job = await small.enqueue('q', 1);
  const stop = new AbortController();
  const done = [];
  const deadline = setTimeout(() => stop.abort(), 5000);
  await work(small, 'q', {
    ...options('process.exit(0)'),
    signal: stop.signal,
    pollMs: 50,
    staleMs: 1000,
    onJob: (claimed) => { done.push(claimed.id); stop.abort(); },
  });
  clearTimeout(deadline);
  assert.deepEqual(done, [job.id]);
});

test('invalid timers are rejected before the job is claimed', async () => {
  const job = await queue.enqueue('q', 1);
  for (const extra of [{ timeoutMs: 2 ** 31 }, { pollMs: 0 }, { heartbeatMs: -1 }, { staleMs: NaN }]) {
    const stop = new AbortController();
    stop.abort();
    await assert.rejects(work(queue, 'q', { ...options(''), ...extra, signal: stop.signal }), RangeError);
  }
  assert.equal((await queue.get(job.id)).state, 'queued');
});

test('output is bounded across chunks, CRLF, a final partial line and excessive lines', async () => {
  const job = await claimed(null);
  const script = `
    process.stdout.write("x".repeat(2 ** 20) + "\\r");
    setTimeout(() => process.stdout.write("\\nend\\n" + "a\\n".repeat(1010)), 10);`;
  assert.equal((await runJob(queue, job, options(script))).exitCode, 0);
  const events = await queue.events(job.id);
  assert.equal(events.length, 1000);
  assert.equal(events[0].line, 'x'.repeat(8192));
  assert.equal(events[1].line, 'end');
  const other = await claimed(null);
  await runJob(queue, other, options('process.stdout.write("a\\r\\nb\\rc")'));
  assert.deepEqual((await queue.events(other.id)).map(e => e.line), ['a', 'b', 'c']);
});

test('a superseded claim cannot even start the program', async () => {
  const old = await claimed(1);
  await queue.finish(old.id, 'w1', { exitCode: 1 }, old.attempt);
  await queue.retry(old.id);
  await queue.claim('q', 'w1');
  assert.equal(await runJob(queue, old, options('console.log("unexpected")')), null);
  assert.deepEqual(await queue.events(old.id), []);
});

test('invalid commands and arguments leave pending work untouched', async () => {
  const job = await queue.enqueue('q', 1);
  for (const extra of [{ command: '' }, { args: ['bad\0arg'] }, { args: 'wrong' }]) {
    await assert.rejects(work(queue, 'q', { ...options(''), ...extra }), TypeError);
    assert.equal((await queue.get(job.id)).state, 'queued');
  }
});

test('shutdown during the ownership check returns a claim before starting a program', async () => {
  const job = await claimed(1);
  const stop = new AbortController();
  const guarded = { ...queue, async heartbeat(...args) {
    stop.abort();
    return queue.heartbeat(...args);
  } };
  assert.equal(await runJob(guarded, job, options('console.log("unexpected")', { signal: stop.signal })), null);
  assert.deepEqual(await queue.events(job.id), []);
  assert.equal((await queue.get(job.id)).state, 'queued');
});
