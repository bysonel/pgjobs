import { spawn } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';

const MAX_EVENTS = 1000;
const MAX_LINE = 8192;

function checkTimer(name, ms) {
  if (!Number.isInteger(ms) || ms < 1 || ms > 2_147_483_647) {
    throw new RangeError(name + ' must be an integer between 1 and 2147483647 ms');
  }
}

function checkProgram(command, args = []) {
  if (typeof command !== 'string' || !command || command.includes('\0')) throw new TypeError('Invalid command');
  if (!Array.isArray(args) || args.some(arg => typeof arg !== 'string' || arg.includes('\0'))) {
    throw new TypeError('Invalid program arguments');
  }
}

// Discard overflow as it arrives, even when a program never writes a newline.
function collectOutput(stream, write) {
  let line = '';
  let seq = 0;
  let afterCR = false;
  const emit = () => {
    write(++seq, line.replaceAll('\u0000', '\ufffd'));
    line = '';
  };
  stream.setEncoding('utf8');
  stream.on('data', chunk => {
    if (seq >= MAX_EVENTS) return;
    const offset = afterCR && chunk.startsWith('\n') ? 1 : 0;
    let start = offset;
    afterCR = chunk.endsWith('\r');
    for (const match of chunk.slice(offset).matchAll(/\r\n?|\n/g)) {
      const end = offset + match.index;
      line += chunk.slice(start, Math.min(end, start + MAX_LINE - line.length));
      emit();
      if (seq >= MAX_EVENTS) return;
      start = end + match[0].length;
    }
    line += chunk.slice(start, start + MAX_LINE - line.length);
  });
  stream.on('end', () => { if (line) emit(); });
}

/**
 * Runs one claimed job: starts the program, writes the payload to its
 * standard input as one JSON line, and stores each line it prints.
 * Resolves with the outcome that was recorded, or null when the job was
 * taken away from this worker before it finished.
 */
export async function runJob(queue, job, { workerId, command, args = [], signal, timeoutMs = 600000, heartbeatMs = 5000 }) {
  checkTimer('timeoutMs', timeoutMs);
  checkTimer('heartbeatMs', heartbeatMs);
  checkProgram(command, args);
  if (!await queue.heartbeat(job.id, workerId, job.attempt)) return null;
  if (signal?.aborted) {
    await queue.release(job.id, workerId, job.attempt);
    return null;
  }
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
  let checking = false;
  let exitedAlready = false;
  const beat = setInterval(async () => {
    if (checking) return;
    checking = true;
    const owned = await queue.heartbeat(job.id, workerId, job.attempt).catch(() => true);
    checking = false;
    if (!owned && !exitedAlready) stop('lost');
  }, heartbeatMs);

  const exited = new Promise((resolve) => {
    child.once('error', () => resolve({ error: 'spawn_failed' }));
    child.once('close', (code, signal) => resolve({ code, signal }));
  });

  child.stdin.on('error', () => {});
  child.stdin.end(JSON.stringify(job.payload) + '\n');

  const writes = [];
  collectOutput(child.stdout, (seq, line) => {
    writes.push(queue.addEvent(job.id, job.attempt, seq, line).catch(() => {}));
  });

  const result = await exited;
  exitedAlready = true;
  clearTimeout(timer);
  clearInterval(beat);
  await Promise.all(writes);

  if (reason === 'lost') return null;
  let outcome;
  if (result.error) outcome = { exitCode: null, error: result.error };
  else if (reason === 'timeout') outcome = { exitCode: null, error: 'timeout' };
  else if (result.code === null) outcome = { exitCode: null, error: `signal_${result.signal}` };
  else outcome = { exitCode: result.code, error: null };
  return (await queue.finish(job.id, workerId, outcome, job.attempt)) ? outcome : null;
}

/**
 * Claims and runs jobs from one queue until the signal aborts. A job that is
 * already running when the signal aborts is allowed to finish.
 */
export async function work(queue, name, options) {
  const { workerId, command, signal, once = false, pollMs = 1000, heartbeatMs = 5000, staleMs = 30000, timeoutMs = 600000, onJob } = options;
  for (const [key, ms] of Object.entries({ pollMs, heartbeatMs, staleMs, timeoutMs })) checkTimer(key, ms);
  checkProgram(command, options.args);
  if (staleMs < heartbeatMs * 2) throw new RangeError('staleMs must be at least twice heartbeatMs');
  // A notification ends the wait early. Without one the worker still polls.
  let wake = new AbortController();
  const stopWaiting = () => wake.abort();
  signal?.addEventListener('abort', stopWaiting);
  const unsubscribe = once ? null : await queue.subscribe?.(name, stopWaiting).catch(() => null);
  try {
    for (;;) {
      // Armed before claiming, so a job added during the claim is not missed.
      wake = new AbortController();
      if (signal?.aborted) break;
      await queue.reap(name, staleMs);
      if (signal?.aborted) break;
      const job = await queue.claim(name, workerId);
      if (signal?.aborted) {
        if (job) await queue.release(job.id, workerId, job.attempt);
        break;
      }
      if (!job) {
        if (once) break;
        await sleep(pollMs, undefined, { signal: wake.signal }).catch(() => {});
        continue;
      }
      const outcome = await runJob(queue, job, { ...options, workerId, timeoutMs, heartbeatMs });
      onJob?.(job, outcome);
      if (once) break;
    }
  } finally {
    signal?.removeEventListener('abort', stopWaiting);
    await unsubscribe?.();
  }
}
