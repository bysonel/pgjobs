import assert from 'node:assert/strict';
import { after, beforeEach, test } from 'node:test';
import { createQueue } from '../src/index.js';
import { freshQueue } from './helpers.js';

const { pool, queue, close } = await freshQueue();
beforeEach(() => pool.query('truncate pgjobs_jobs cascade'));
after(close);

const decision = { actor: 'ops-1', reason: 'Verified the release on the target', ifAttempt: 1 };

async function interrupt() {
  const job = await queue.claim('deploy', 'w');
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '1 hour' where id = $1", [job.id]);
  assert.deepEqual(await queue.reap('deploy', 30000), [job.id]);
  return job;
}

test('history records every transition once and keeps the previous outcome after retry', async () => {
  const args = ['deploy', { secret: 'private' }, { dedupeKey: 'release' }];
  const { id } = await queue.enqueue(...args);
  await queue.enqueue(...args);
  await queue.claim('deploy', 'w');
  await queue.heartbeat(id, 'w', 1);
  await queue.finish(id, 'w', { exitCode: 3 }, 1);
  assert.equal(await queue.retry(id, { ...decision, reason: 'Fixed the config' }), true);
  const pending = await queue.get(id);
  for (const key of ['exitCode', 'error', 'startedAt', 'finishedAt', 'workerId']) assert.equal(pending[key], null);
  await queue.claim('deploy', 'w');
  assert.equal(await queue.finish(id, 'w', { exitCode: 0 }, 1), false);
  await queue.release(id, 'w', 2);
  await queue.claim('deploy', 'w');
  await queue.finish(id, 'w', { exitCode: 0 }, 3);
  const log = await queue.history(id);
  assert.deepEqual(log.map(e => [e.action, e.attempt, e.state, e.exitCode]), [
    ['enqueue', 0, 'queued', null], ['claim', 1, 'running', null], ['finish', 1, 'failed', 3],
    ['retry', 1, 'queued', null], ['claim', 2, 'running', null], ['release', 2, 'queued', null],
    ['claim', 3, 'running', null], ['finish', 3, 'succeeded', 0],
  ]);
  assert.ok(log.every(e => e.at instanceof Date && !('payload' in e)));
  assert.equal(log[3].actor, 'ops-1');
  assert.equal(log[3].reason, 'Fixed the config');
  assert.equal(log[5].workerId, 'w');
  assert.equal(await queue.prune('deploy', 0), 1);
  assert.deepEqual(await queue.history(id), []);
});

test('resolve releases the lock without running the command or inventing an exit code', async () => {
  const { id } = await queue.enqueue('deploy', 1, { lockKey: 'app' });
  await interrupt();
  const next = await queue.enqueue('deploy', 2, { lockKey: 'app' });
  assert.equal(await queue.claim('deploy', 'other'), null);
  assert.equal(await queue.resolve(id, decision), true);
  assert.equal(await queue.resolve(id, decision), false);
  assert.equal(await queue.finish(id, 'w', { exitCode: 1 }, 1), false);
  const job = await queue.get(id);
  assert.equal(job.state, 'succeeded');
  assert.equal(job.exitCode, null);
  assert.equal(job.error, null);
  assert.equal(job.attempts, 1);
  const log = await queue.history(id);
  assert.deepEqual(log.map(e => e.action), ['enqueue', 'claim', 'interrupt', 'resolve']);
  assert.equal(log[2].error, 'worker_lost');
  assert.equal(log[3].reason, decision.reason);
  assert.equal((await queue.claim('deploy', 'other')).id, next.id);
});

test('a decision about an old attempt cannot change the new interruption', async () => {
  const { id } = await queue.enqueue('deploy', 1);
  await interrupt();
  await queue.retry(id, decision);
  await interrupt();
  for (const name of ['retry', 'resolve', 'abandon']) assert.equal(await queue[name](id, decision), false);
  const results = await Promise.all(['resolve', 'abandon', 'resolve'].map(
    (name, i) => queue[name](id, { ...decision, ifAttempt: 2, actor: 'op' + i }),
  ));
  assert.equal(results.filter(Boolean).length, 1);
  const log = await queue.history(id);
  assert.equal(log.length, 7);
  assert.equal(log.at(-1).actor, 'op' + results.indexOf(true));
  assert.equal(log.at(-1).state, (await queue.get(id)).state);
});

test('the database rolls back the state change if it cannot record history', async () => {
  const { id } = await queue.enqueue('deploy', 1);
  const client = await pool.connect();
  try {
    await client.query('begin');
    await client.query("alter table pgjobs_history add constraint no_cancel check (action <> 'cancel')");
    await client.query('savepoint before_cancel');
    await assert.rejects(createQueue(client).cancel(id), { code: '23514' });
    await client.query('rollback to before_cancel');
    assert.equal((await createQueue(client).get(id)).state, 'queued');
    assert.equal((await createQueue(client).history(id)).length, 1);
  } finally {
    await client.query('rollback');
    client.release();
  }
});

test('migration snapshots existing jobs once and preserves their output', async () => {
  const { id } = await queue.enqueue('deploy', 1);
  await queue.claim('deploy', 'w');
  await queue.addEvent(id, 1, 1, 'ok');
  await queue.finish(id, 'w', { exitCode: 0 }, 1);
  await pool.query('delete from pgjobs_history where job_id = $1', [id]);
  await queue.migrate();
  await queue.migrate();
  const log = await queue.history(id);
  assert.deepEqual(log.map(e => [e.action, e.attempt, e.state]), [['snapshot', 1, 'succeeded']]);
  assert.equal((await queue.events(id))[0].line, 'ok');
});

test('concurrent decisions about one interruption produce just one accepted change', async () => {
  const { id } = await queue.enqueue('deploy', 1);
  await interrupt();
  const results = await Promise.all([
    queue.abandon(id, decision),
    queue.retry(id, { ...decision, ifState: 'interrupted' }),
    queue.resolve(id, decision),
  ]);
  assert.equal(results.filter(Boolean).length, 1);
  assert.equal((await queue.history(id)).length, 4);
});
