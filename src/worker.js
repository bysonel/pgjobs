import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';

const MAX_EVENTS = 1000;
const MAX_LINE = 8192;

/**
 * Runs one claimed job: starts the program, writes the payload to its
 * standard input as one JSON line, and stores each line it prints.
 * Resolves with the outcome that was recorded, or null when the job was
 * taken away from this worker before it finished.
 */
export async function runJob(queue, job, { workerId, command, args = [], timeoutMs, heartbeatMs }) {
  // The program leads its own process group, so stopping it also stops the
  // processes it started. Otherwise a child that keeps standard output open
  // holds the job past its timeout.
  const child = spawn(command, args, {
    stdio: ['pipe', 'pipe', 'ignore'],
    env: { ...process.env, PGJOBS_JOB_ID: job.id, PGJOBS_ATTEMPT: String(job.attempt) },
    detached: true,
  });

  let reason = null;
  const stop = (why) => {
    reason ??= why;
    try {
      process.kill(-child.pid, 'SIGKILL');
    } catch {
      child.kill('SIGKILL');
    }
  };
  const timer = setTimeout(() => stop('timeout'), timeoutMs);
  const beat = setInterval(async () => {
    const owned = await queue.heartbeat(job.id, workerId).catch(() => true);
    if (!owned) stop('lost');
  }, heartbeatMs);

  const exited = new Promise((resolve) => {
    child.once('error', () => resolve({ error: 'spawn_failed' }));
    child.once('close', (code, signal) => resolve({ code, signal }));
  });

  child.stdin.on('error', () => {});
  child.stdin.end(JSON.stringify(job.payload) + '\n');

  let seq = 0;
  const writes = [];
  createInterface({ input: child.stdout }).on('line', (line) => {
    if (seq >= MAX_EVENTS) return;
    seq += 1;
    // PostgreSQL text cannot hold U+0000. A line that still fails to store is
    // dropped, so one bad line cannot crash the worker while the program runs.
    const stored = line.slice(0, MAX_LINE).replaceAll('\u0000', '\ufffd');
    writes.push(queue.addEvent(job.id, job.attempt, seq, stored).catch(() => {}));
  });

  const result = await exited;
  clearTimeout(timer);
  clearInterval(beat);
  await Promise.all(writes);

  if (reason === 'lost') return null;
  let outcome;
  if (result.error) outcome = { exitCode: null, error: result.error };
  else if (reason === 'timeout') outcome = { exitCode: null, error: 'timeout' };
  else if (result.code === null) outcome = { exitCode: null, error: `signal_${result.signal}` };
  else outcome = { exitCode: result.code, error: null };
  return (await queue.finish(job.id, workerId, outcome)) ? outcome : null;
}

/**
 * Claims and runs jobs from one queue until the signal aborts. A job that is
 * already running when the signal aborts is allowed to finish.
 */
export async function work(queue, name, options) {
  const { workerId, signal, pollMs = 1000, heartbeatMs = 5000, staleMs = 30000, timeoutMs = 600000, onJob } = options;
  if (staleMs < heartbeatMs * 2) throw new RangeError('staleMs must be at least twice heartbeatMs');
  // A notification ends the wait early. Without one the worker still polls.
  let wake = new AbortController();
  const stopWaiting = () => wake.abort();
  signal?.addEventListener('abort', stopWaiting);
  const unsubscribe = await queue.subscribe?.(name, stopWaiting).catch(() => null);
  try {
    for (;;) {
      // Armed before claiming, so a job added during the claim is not missed.
      wake = new AbortController();
      if (signal?.aborted) break;
      await queue.reap(name, staleMs);
      const job = await queue.claim(name, workerId);
      if (!job) {
        await sleep(pollMs, undefined, { signal: wake.signal }).catch(() => {});
        continue;
      }
      const outcome = await runJob(queue, job, { ...options, workerId, timeoutMs, heartbeatMs });
      onJob?.(job, outcome);
    }
  } finally {
    signal?.removeEventListener('abort', stopWaiting);
    await unsubscribe?.();
  }
}
