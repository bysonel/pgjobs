import assert from 'node:assert/strict';
import { after, beforeEach, test } from 'node:test';
import { freshQueue } from './helpers.js';

const { pool, queue, close } = await freshQueue();
beforeEach(() => pool.query('truncate pgjobs_jobs cascade'));
after(close);

test('enqueueing the same dedupe key twice yields one job', async () => {
  const first = await queue.enqueue('mail', { to: 'a' }, { dedupeKey: 'order-1' });
  const second = await queue.enqueue('mail', { to: 'b' }, { dedupeKey: 'order-1' });
  const other = await queue.enqueue('sms', { to: 'a' }, { dedupeKey: 'order-1' });
  const plain = await Promise.all([queue.enqueue('mail', 1), queue.enqueue('mail', 1)]);

  assert.deepEqual([first.created, second.created, other.created], [true, false, true]);
  assert.equal(second.id, first.id);
  assert.notEqual(other.id, first.id);
  assert.notEqual(plain[0].id, plain[1].id);
  assert.deepEqual((await queue.get(first.id)).payload, { to: 'a' });

  const racing = await Promise.all(Array.from({ length: 20 }, () => queue.enqueue('mail', 1, { dedupeKey: 'burst' })));
  assert.equal(new Set(racing.map((r) => r.id)).size, 1);
  assert.equal(racing.filter((r) => r.created).length, 1);
});

test('claims the oldest queued job and counts the attempt', async () => {
  const a = await queue.enqueue('q', 'a');
  const b = await queue.enqueue('q', 'b');
  const first = await queue.claim('q', 'w1');
  const second = await queue.claim('q', 'w1');
  assert.deepEqual([first.id, second.id], [a.id, b.id]);
  assert.equal(first.attempt, 1);
  assert.equal(await queue.claim('q', 'w1'), null);
  assert.equal(await queue.claim('other', 'w1'), null);
});

test('only one job per lock key runs, even when workers claim together', async () => {
  for (let i = 0; i < 20; i += 1) await queue.enqueue('deploy', i, { lockKey: 'env-1' });
  await queue.enqueue('deploy', 'free', { lockKey: 'env-2' });

  const claims = await Promise.all(Array.from({ length: 10 }, (_, i) => queue.claim('deploy', `w${i}`)));
  const held = claims.filter(Boolean);
  assert.equal(held.filter((job) => job.lockKey === 'env-1').length, 1);
  assert.equal(held.filter((job) => job.lockKey === 'env-2').length, 1);

  const running = held.find((job) => job.lockKey === 'env-1');
  const { rows } = await pool.query("select worker_id from pgjobs_jobs where id = $1 and state = 'running'", [running.id]);
  assert.equal(await queue.claim('deploy', 'late'), null);
  assert.equal(await queue.finish(running.id, rows[0].worker_id, { exitCode: 0 }), true);
  const next = await queue.claim('deploy', 'late');
  assert.equal(next.lockKey, 'env-1');
  assert.notEqual(next.id, running.id);
});

test('a job whose worker vanished is interrupted and holds its lock until someone decides', async () => {
  const stuck = await queue.enqueue('deploy', 'first', { lockKey: 'env-1' });
  const waiting = await queue.enqueue('deploy', 'second', { lockKey: 'env-1' });
  await queue.claim('deploy', 'w1');

  assert.deepEqual(await queue.reap('deploy', 60_000), []);
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '2 minutes' where id = $1", [stuck.id]);
  assert.deepEqual(await queue.reap('deploy', 60_000), [stuck.id]);
  assert.equal((await queue.get(stuck.id)).state, 'interrupted');
  assert.equal(await queue.claim('deploy', 'w2'), null, 'the interrupted job must not be run again by itself');

  // The worker that vanished comes back and reports. Its result is ignored.
  assert.equal(await queue.heartbeat(stuck.id, 'w1'), false);
  assert.equal(await queue.finish(stuck.id, 'w1', { exitCode: 0 }), false);
  assert.equal((await queue.get(stuck.id)).state, 'interrupted');

  assert.equal(await queue.abandon(stuck.id), true);
  assert.equal((await queue.get(stuck.id)).error, 'abandoned');
  assert.equal((await queue.claim('deploy', 'w2')).id, waiting.id);
});

test('retry queues a failed or interrupted job again and nothing else', async () => {
  const job = await queue.enqueue('q', 'x');
  assert.equal(await queue.retry(job.id), false, 'queued');
  await queue.claim('q', 'w1');
  assert.equal(await queue.retry(job.id), false, 'running');
  assert.equal(await queue.abandon(job.id), false, 'running');
  await queue.finish(job.id, 'w1', { exitCode: 2 });
  assert.equal((await queue.get(job.id)).state, 'failed');

  assert.equal(await queue.retry(job.id), true);
  const again = await queue.claim('q', 'w2');
  assert.equal(again.id, job.id);
  assert.equal(again.attempt, 2);
  assert.equal(await queue.finish(job.id, 'w2', { exitCode: 0 }, again.attempt), true);
  assert.equal((await queue.get(job.id)).state, 'succeeded');
  assert.equal(await queue.retry(job.id), false, 'succeeded');
});

test('rejects keys that are empty or contain spaces', async () => {
  await assert.rejects(queue.enqueue('', 1), TypeError);
  await assert.rejects(queue.enqueue('q', 1, { lockKey: 'two words' }), TypeError);
  await assert.rejects(queue.claim('q', ''), TypeError);
});

test('list shows the newest jobs of a queue and can filter by state', async () => {
  const a = await queue.enqueue('deploy', 'a', { lockKey: 'env-1' });
  const b = await queue.enqueue('deploy', 'b');
  await queue.enqueue('other', 'c');
  await queue.claim('deploy', 'w1');
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '1 hour' where id = $1", [a.id]);
  await queue.reap('deploy', 1000);

  assert.deepEqual((await queue.list('deploy')).map((job) => job.id), [b.id, a.id]);
  assert.deepEqual((await queue.list('deploy', { state: 'interrupted' })).map((job) => job.id), [a.id]);
  assert.deepEqual((await queue.list('deploy', { limit: 1 })).map((job) => job.id), [b.id]);
  assert.equal((await queue.list('deploy', { state: 'interrupted' }))[0].lockKey, 'env-1');
  await assert.rejects(queue.list('deploy', { state: 'lost' }), TypeError);
  await assert.rejects(queue.list('deploy', { limit: 0 }), RangeError);
});

test('cancel stops a job that has not started and nothing else', async () => {
  const waiting = await queue.enqueue('q', 'x', { lockKey: 'env-1' });
  const next = await queue.enqueue('q', 'y', { lockKey: 'env-1' });
  assert.equal(await queue.cancel(waiting.id), true);
  const canceled = await queue.get(waiting.id);
  assert.deepEqual([canceled.state, canceled.error], ['failed', 'canceled']);
  assert.ok(canceled.finishedAt);
  assert.equal(await queue.cancel(waiting.id), false, 'already canceled');

  assert.equal((await queue.claim('q', 'w1')).id, next.id);
  assert.equal(await queue.cancel(next.id), false, 'running');
});

test('prune deletes old finished jobs with their output and keeps the rest', async () => {
  const done = await queue.enqueue('q', 'done');
  const recent = await queue.enqueue('q', 'recent');
  const stuck = await queue.enqueue('q', 'stuck');
  const waiting = await queue.enqueue('q', 'waiting');
  const elsewhere = await queue.enqueue('other', 'elsewhere');
  for (const [job, exitCode] of [[done, 0], [recent, 1]]) {
    await queue.claim('q', 'w1');
    await queue.finish(job.id, 'w1', { exitCode });
  }
  await queue.addEvent(done.id, 1, 1, 'line');
  await queue.claim('q', 'w1');
  await pool.query("update pgjobs_jobs set heartbeat_at = now() - interval '1 hour' where id = $1", [stuck.id]);
  await queue.reap('q', 1000);
  await queue.claim('other', 'w1');
  await queue.finish(elsewhere.id, 'w1', { exitCode: 0 });
  await pool.query("update pgjobs_jobs set finished_at = now() - interval '10 days' where id = any($1)", [[done.id, stuck.id, elsewhere.id]]);

  assert.equal(await queue.prune('q', 7 * 86_400_000), 1);
  assert.equal(await queue.get(done.id), null);
  assert.deepEqual(await queue.events(done.id), []);
  for (const job of [recent, stuck, waiting, elsewhere]) assert.ok(await queue.get(job.id), 'kept');
  await assert.rejects(queue.prune('q', -1), RangeError);
});
