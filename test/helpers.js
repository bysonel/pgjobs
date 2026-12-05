import pg from 'pg';
import { createQueue } from '../src/index.js';

export const DATABASE_URL =
  process.env.TEST_DATABASE_URL ?? 'postgres://pgjobs:local-only@127.0.0.1:55455/pgjobs';

/** A pool and queue on empty tables. Call close() when the test file is done. */
export async function freshQueue() {
  const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 12 });
  const queue = createQueue(pool);
  await queue.migrate();
  await pool.query('truncate pgjobs_jobs cascade');
  return { pool, queue, close: () => pool.end() };
}
