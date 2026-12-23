import assert from 'node:assert/strict';
import { after, beforeEach, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { freshQueue } from './helpers.js';
import { createQueue, runJob, work } from '../src/index.js';

const { pool, queue, close } = await freshQueue();
beforeEach(() => pool.query('truncate pgjobs_jobs cascade'));
after(close);

async function interrupt(id) {
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '1 hour' where id = $1", [id]);
  assert.deepEqual(await queue.reap('q', 30_000), [id]);
}

test('only the current attempt can heartbeat or finish when an ID is reused', async () => {
  const { id } = await queue.enqueue('q', 1);
  const old = await queue.claim('q', 'same');
  await interrupt(id);
  await queue.retry(id);
  const current = await queue.claim('q', 'same');
  assert.equal(current.attempt, 2);
  assert.equal(await queue.heartbeat(id, 'same', old.attempt), false);
  assert.equal(await queue.heartbeat(id, 'same', current.attempt), true);
  assert.equal(await queue.finish(id, 'same', { exitCode: 0 }, old.attempt), false);
  assert.equal(await queue.finish(id, 'same', { exitCode: 0 }), false);
  assert.equal(await queue.finish(id, 'other', { exitCode: 0 }, current.attempt), false);
  assert.equal(await queue.finish(id, 'same', { exitCode: 1 }, current.attempt), true);
  assert.equal((await queue.get(id)).state, 'failed');
});

test('a delayed result cannot turn a failed retry into a success', async () => {
  const { id } = await queue.enqueue('q', 1);
  const first = await queue.claim('q', 'same');
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  let entered;
  const finishing = new Promise(resolve => { entered = resolve; });
  const slow = { ...queue, async finish(...args) {
    entered();
    await gate;
    return queue.finish(...args);
  } };
  const opts = { workerId: 'same', command: process.execPath, timeoutMs: 5000, heartbeatMs: 100 };
  const pending = runJob(slow, first, { ...opts, args: ['-e', 'console.log("old")'] });
  await finishing;
  await interrupt(id);
  await queue.retry(id);
  const next = await queue.claim('q', 'same');
  release();
  assert.equal(await pending, null);
  const result = await runJob(queue, next, { ...opts, args: ['-e', 'console.log("new"); process.exitCode = 1'] });
  assert.equal(result.exitCode, 1);
  assert.equal((await queue.get(id)).state, 'failed');
  assert.deepEqual((await queue.events(id)).map(e => [e.attempt, e.line]), [[1, 'old'], [2, 'new']]);
});

for (const stage of ['reap', 'claim']) {
  test('shutdown during ' + stage + ' leaves the job available without spawning it', async () => {
    const { id } = await queue.enqueue('q', 'payload', { lockKey: 'a' });
    const stop = new AbortController();
    const wrapped = { ...queue, async [stage](...args) {
      const pending = queue[stage](...args);
      stop.abort();
      return pending;
    } };
    await work(wrapped, 'q', { workerId: 'w', command: 'cat', signal: stop.signal });
    const row = await queue.get(id);
    assert.equal(row.state, 'queued');
    assert.equal(row.attempts, stage === 'claim' ? 1 : 0);
    assert.equal(row.workerId, null);
    assert.deepEqual(await queue.events(id), []);
    const next = await queue.claim('q', 'w');
    assert.equal(next.attempt, row.attempts + 1);
    if (stage === 'claim') assert.equal(await queue.release(id, 'w', 1), false);
    assert.equal((await queue.get(id)).state, 'running');
  });
}

test('parallel enqueue, claim and finish across independent locks', async () => {
  const jobs = await Promise.all(Array.from({ length: 96 }, (_, i) =>
    queue.enqueue('q', i % 48, { dedupeKey: 'order-' + (i % 48), lockKey: 'group-' + (i % 6) })));
  assert.equal(jobs.filter(j => j.created).length, 48);
  const seen = new Set();
  for (let round = 0; round < 48 && seen.size < 48; round++) {
    const claims = await Promise.all(Array.from({ length: 12 }, (_, i) => queue.claim('q', 'w' + i)));
    const active = claims.filter(Boolean);
    assert.ok(active.length > 0);
    assert.equal(new Set(active.map(job => job.lockKey)).size, active.length);
    await Promise.all(claims.map(async (job, i) => {
      if (!job) return;
      assert.ok(!seen.has(job.id));
      seen.add(job.id);
      assert.equal(await queue.finish(job.id, 'w' + i, { exitCode: 0 }, job.attempt), true);
    }));
  }
  assert.equal(seen.size, 48);
  assert.equal((await queue.list('q', { state: 'succeeded' })).length, 48);
});

test('a lost heartbeat stops the old process even when its replacement uses the same ID', async () => {
  const { id } = await queue.enqueue('q', 1);
  const old = await queue.claim('q', 'fixed');
  const pending = runJob(queue, old, {
    workerId: 'fixed', command: process.execPath,
    args: ['-e', 'console.log("running"); setTimeout(() => {}, 60000)'],
    heartbeatMs: 200, timeoutMs: 5000,
  });
  for (let i = 0; i < 100 && !(await queue.events(id)).length; i++) await sleep(20);
  assert.equal((await queue.events(id))[0].line, 'running');
  await pool.query("update pgjobs_jobs set state = 'interrupted' where id = $1", [id]);
  await queue.retry(id);
  const current = await queue.claim('q', 'fixed');
  const start = Date.now();
  assert.equal(await pending, null);
  assert.ok(Date.now() - start < 3000);
  assert.equal((await queue.get(id)).state, 'running');
  assert.equal(await queue.finish(id, 'fixed', { exitCode: 0 }, current.attempt), true);
});

test('a simultaneous prune between a conflict and a lookup allows a fresh enqueue', async () => {
  const { id } = await queue.enqueue('q', 1, { dedupeKey: 'order' });
  await queue.cancel(id);
  let pruned = false;
  const racing = createQueue({ async query(sql, params) {
    if (!pruned && sql.startsWith('select id from pgjobs_jobs')) {
      pruned = true;
      assert.equal(await queue.prune('q', 0), 1);
    }
    return pool.query(sql, params);
  } });
  const replaced = await racing.enqueue('q', 2, { dedupeKey: 'order' });
  assert.ok(pruned && replaced.created);
  assert.notEqual(replaced.id, id);
  assert.equal((await queue.get(replaced.id)).payload, 2);
});

test('invalid recovery windows cannot interrupt live jobs', async () => {
  const { id } = await queue.enqueue('q', 1);
  await queue.claim('q', 'runner');
  for (const ms of [-1, 0, Infinity, NaN]) await assert.rejects(queue.reap('q', ms), RangeError);
  assert.equal((await queue.get(id)).state, 'running');
});

test('the database also guards interrupted locks across competing snapshots', async () => {
  await queue.enqueue('q', 1, { lockKey: 'deploy' });
  const { id } = await queue.claim('q', 'runner');
  await interrupt(id);
  const other = await queue.enqueue('q', 2, { lockKey: 'deploy' });
  await assert.rejects(pool.query("update pgjobs_jobs set state = 'running' where id = $1", [other.id]),
    { code: '23505' });
  assert.equal(await queue.abandon(id), true);
  assert.equal((await queue.claim('q', 'runner')).id, other.id);
});
