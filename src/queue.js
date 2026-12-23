import { readFile } from 'node:fs/promises';

const UNIQUE_VIOLATION = '23505';
// Sent with the queue name whenever a job of that queue may have become
// claimable: added, queued again, or a lock key released.
const CHANNEL = 'pgjobs';
export const STATES = ['queued', 'running', 'succeeded', 'failed', 'interrupted'];
const COLUMNS = `id, queue, payload, dedupe_key as "dedupeKey", lock_key as "lockKey", state, attempts,
  worker_id as "workerId", exit_code as "exitCode", error,
  created_at as "createdAt", started_at as "startedAt", finished_at as "finishedAt"`;
const KEY = /^[\x21-\x7e]{1,200}$/;

function checkKey(name, value, required) {
  if (value == null && !required) return;
  if (typeof value !== 'string' || !KEY.test(value)) {
    throw new TypeError(`${name} must be 1 to 200 printable ASCII characters without spaces`);
  }
}

/**
 * Queue operations on a `pg` pool. PostgreSQL serializes competing claims.
 */
export function createQueue(pool) {
  const one = async (text, values) => (await pool.query(text, values)).rows[0] ?? null;

  // State, history and any wake-up commit together. A rejected change logs nothing.
  async function change(action, sql, params, { actor, reason, notify = false } = {}) {
    const n = params.length;
    const worker = action === 'release' ? '$2' : 'worker_id';
    const data = action === 'claim' ? ', payload, lock_key' : '';
    const { rows } = await pool.query(
      `with changed as (
         ${sql}
         returning id, attempts, state, queue, worker_id, exit_code, error${data}
       ),
       logged as (
         insert into pgjobs_history (job_id, attempt, action, state, worker_id, exit_code, error, actor, reason)
         select id, attempts, $${n + 1}, state, ${worker}, exit_code, error, $${n + 2}, $${n + 3}
         from changed
       )
       select id, queue, attempts as attempt${action === 'claim' ? ', payload, lock_key as "lockKey"' : ''}
         ${notify ? `, pg_notify('${CHANNEL}', queue)` : ''}
       from changed`,
      [...params, action, actor ?? null, reason ?? null],
    );
    return rows;
  }

  async function decide(action, id, states, update, { actor, reason, ifAttempt } = {}) {
    if (ifAttempt !== undefined && (!Number.isInteger(ifAttempt) || ifAttempt < 0 || ifAttempt > 2147483647)) {
      throw new TypeError('ifAttempt must be an integer from 0 to 2147483647');
    }
    if (action === 'resolve' && !(ifAttempt > 0)) throw new TypeError('resolve requires a positive --if-attempt');
    if (action === 'resolve' || actor !== undefined || reason !== undefined) {
      checkKey('actor', actor, true);
      if (typeof reason !== 'string' || !reason.trim() || reason.length > 500 || /[\x00-\x1f\x7f]/.test(reason)) {
        throw new TypeError('reason must be a nonblank single line of up to 500 characters');
      }
    }
    const rows = await change(action,
      `update pgjobs_jobs set ${update}
       where id = $1 and ($2::integer is null or attempts = $2) and state = any($3::text[])`,
      [id, ifAttempt ?? null, states], { actor, reason, notify: true });
    return rows.length === 1;
  }

  return {
    /** Creates the tables and indexes. Safe to run again. */
    async migrate() {
      await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
    },

    /**
     * Adds a job. With a dedupeKey, a second call with the same queue and key
     * returns the first job instead of adding another.
     */
    async enqueue(queue, payload, { dedupeKey, lockKey } = {}) {
      checkKey('queue', queue, true);
      checkKey('dedupeKey', dedupeKey);
      checkKey('lockKey', lockKey);
      // A concurrent prune can remove a conflicting row before the lookup.
      for (;;) {
        const [created] = await change('enqueue',
          `insert into pgjobs_jobs (queue, payload, dedupe_key, lock_key)
           values ($1, $2::jsonb, $3, $4)
           on conflict (queue, dedupe_key) where dedupe_key is not null do nothing`,
          [queue, JSON.stringify(payload ?? null), dedupeKey ?? null, lockKey ?? null],
          { notify: true },
        );
        if (created) return { id: created.id, created: true };
        const existing = await one('select id from pgjobs_jobs where queue = $1 and dedupe_key = $2', [queue, dedupeKey]);
        if (existing) return { id: existing.id, created: false };
      }
    },

    /**
     * Takes the oldest queued job whose lock key is free and marks it running.
     * A lock key is held by a running job and also by an interrupted one,
     * because nobody knows how far an interrupted job got.
     */
    async claim(queue, workerId) {
      checkKey('queue', queue, true);
      checkKey('workerId', workerId, true);
      try {
        const [job] = await change('claim',
          `with candidate as (
             select j.id from pgjobs_jobs j
             where j.queue = $1 and j.state = 'queued'
               and (j.lock_key is null or not exists (
                 select 1 from pgjobs_jobs held
                 where held.queue = j.queue and held.lock_key = j.lock_key
                   and held.state in ('running', 'interrupted')))
             order by j.created_at, j.id
             for update skip locked
             limit 1)
           update pgjobs_jobs j
           set state = 'running', worker_id = $2, attempts = j.attempts + 1,
               started_at = now(), heartbeat_at = now(),
               finished_at = null, exit_code = null, error = null
           where j.id = (select id from candidate)`,
          [queue, workerId],
        );
        return job ?? null;
      } catch (error) {
        // Another worker started a job with the same lock key first.
        if (error.code === UNIQUE_VIOLATION &&
            ['pgjobs_jobs_one_running_per_lock', 'pgjobs_jobs_one_holder_per_lock'].includes(error.constraint)) return null;
        throw error;
      }
    },

    /** Return a claim that never started. Keep the attempt number spent. */
    async release(id, workerId, attempt) {
      const rows = await change('release',
        `update pgjobs_jobs
         set state = 'queued', worker_id = null, heartbeat_at = null, started_at = null
         where id = $1 and worker_id = $2 and attempts = $3 and state = 'running'`,
        [id, workerId, attempt], { notify: true },
      );
      return rows.length === 1;
    },

    /** An omitted attempt can only refer to the first claim. */
    async heartbeat(id, workerId, attempt = 1) {
      const row = await one(
        `update pgjobs_jobs set heartbeat_at = now()
         where id = $1 and worker_id = $2 and attempts = $3 and state = 'running' returning id`,
        [id, workerId, attempt],
      );
      return row !== null;
    },

    /**
     * Records the outcome. Returns false, and changes nothing, when the job
     * was taken away from this worker in the meantime.
     */
    async finish(id, workerId, { exitCode = null, error = null } = {}, attempt = 1) {
      const state = exitCode === 0 && error === null ? 'succeeded' : 'failed';
      const rows = await change('finish',
        `update pgjobs_jobs
         set state = $3, exit_code = $4, error = $5, finished_at = now()
         where id = $1 and worker_id = $2 and attempts = $6 and state = 'running'`,
        [id, workerId, state, exitCode, error, attempt], { notify: true },
      );
      return rows.length === 1;
    },

    /** Stores one line of output for the current attempt. */
    async addEvent(id, attempt, seq, line) {
      await pool.query(
        'insert into pgjobs_events (job_id, attempt, seq, line) values ($1, $2, $3, $4) on conflict do nothing',
        [id, attempt, seq, line],
      );
    },

    /**
     * Marks running jobs with no heartbeat for staleMs as interrupted and
     * returns their ids. They are not queued again automatically.
     */
    async reap(queue, staleMs) {
      checkKey('queue', queue, true);
      if (!Number.isFinite(staleMs) || staleMs <= 0) throw new RangeError('staleMs must be positive');
      const rows = await change('interrupt',
        `update pgjobs_jobs
         set state = 'interrupted', error = 'worker_lost', finished_at = now()
         where queue = $1 and state = 'running'
           and heartbeat_at < now() - ($2::double precision * interval '1 millisecond')`,
        [queue, staleMs],
      );
      return rows.map((row) => row.id);
    },

    async retry(id, options = {}) {
      const states = ['failed', 'interrupted'];
      const { ifState } = options;
      if (ifState !== undefined && !states.includes(ifState)) {
        throw new TypeError('ifState must be failed or interrupted');
      }
      return decide('retry', id, ifState === undefined ? states : [ifState],
        `state = 'queued', worker_id = null, heartbeat_at = null, started_at = null,
         finished_at = null, exit_code = null, error = null`, options);
    },

    abandon(id, options) {
      return decide('abandon', id, ['interrupted'],
        `state = 'failed', error = 'abandoned', finished_at = now()`, options);
    },

    // The operator confirmed the external result. The exit code is unknown.
    resolve(id, options) {
      return decide('resolve', id, ['interrupted'],
        `state = 'succeeded', error = null, exit_code = null, finished_at = now()`, options);
    },

    cancel(id, options) {
      return decide('cancel', id, ['queued'],
        `state = 'failed', error = 'canceled', finished_at = now()`, options);
    },

    /**
     * Calls onWake whenever a job of the queue may have become claimable.
     * Listens on a connection of its own, outside the pool, so a worker on a
     * pool of one connection can still claim jobs. A notification can be
     * missed while that connection is down, so callers keep polling as well.
     * Returns a function that closes the connection.
     */
    async subscribe(queue, onWake) {
      checkKey('queue', queue, true);
      const client = new pool.Client(pool.options);
      const onNotification = (message) => {
        if (message.channel === CHANNEL && message.payload === queue) onWake();
      };
      client.on('notification', onNotification);
      // Without a listener a dropped connection would crash the process.
      client.on('error', () => {});
      try {
        await client.connect();
        await client.query(`listen ${CHANNEL}`);
      } catch (error) {
        await client.end().catch(() => {});
        throw error;
      }
      return async () => {
        client.off('notification', onNotification);
        await client.end().catch(() => {});
      };
    },

    async history(id) {
      const { rows } = await pool.query(
        `select attempt, action, state, worker_id as "workerId", exit_code as "exitCode", error, actor, reason, at
         from pgjobs_history where job_id = $1 order by seq`, [id],
      );
      return rows;
    },

    /**
     * Deletes succeeded and failed jobs, with their output, that finished more
     * than olderThanMs ago. Interrupted jobs are kept until someone decides.
     * Returns how many jobs were deleted.
     */
    async prune(queue, olderThanMs) {
      checkKey('queue', queue, true);
      if (!Number.isFinite(olderThanMs) || olderThanMs < 0) throw new RangeError('olderThanMs must be zero or more');
      const { rowCount } = await pool.query(
        `delete from pgjobs_jobs
         where queue = $1 and state in ('succeeded', 'failed')
           and finished_at < now() - ($2::double precision * interval '1 millisecond')`,
        [queue, olderThanMs],
      );
      return rowCount;
    },

    /** Jobs of one queue, newest first, optionally in one state. */
    async list(queue, { state, limit = 50 } = {}) {
      checkKey('queue', queue, true);
      if (state != null && !STATES.includes(state)) throw new TypeError(`state must be one of ${STATES.join(', ')}`);
      if (!Number.isInteger(limit) || limit < 1 || limit > 1000) throw new RangeError('limit must be a whole number from 1 to 1000');
      const { rows } = await pool.query(
        `select ${COLUMNS} from pgjobs_jobs
         where queue = $1 and ($2::text is null or state = $2)
         order by created_at desc, id desc limit $3`,
        [queue, state ?? null, limit],
      );
      return rows;
    },

    async get(id) {
      return one(`select ${COLUMNS} from pgjobs_jobs where id = $1`, [id]);
    },

    async events(id, attempt) {
      const { rows } = await pool.query(
        'select attempt, seq, line from pgjobs_events where job_id = $1 and ($2::int is null or attempt = $2) order by attempt, seq',
        [id, attempt ?? null],
      );
      return rows;
    },
  };
}
