# pgjobs

A job queue for Node.js 20 or later that keeps its state in PostgreSQL and runs each job as a separate program. A job's payload goes to the program's standard input as one JSON line, and every line the program prints is stored with the job.

```sh
npm ci
export DATABASE_URL=postgres://user:password@localhost/app
bin/pgjobs.js migrate
bin/pgjobs.js enqueue probes --dedupe nightly-2026-12-05 --lock fleet-a --payload "$(cat request.json)"
bin/pgjobs.js work probes -- ./hostprobe
bin/pgjobs.js show <job id>
```

## Guarantees

- **One job per dedupe key.** Enqueueing again with the same queue and dedupe key returns the existing job instead of adding a second one, including when the calls race.
- **One running job per lock key.** Jobs with the same lock key run one after another, even with many workers. A partial unique index enforces this, so two workers claiming at the same moment cannot both win.
- **Interrupted jobs wait for a person.** A running job whose worker stops sending heartbeats becomes `interrupted`. It keeps its lock key and is not run again automatically, because nobody knows how far it got. `retry` queues it again and `abandon` releases the lock.
- **A late result is discarded.** A worker that lost its job, for example after a long network pause, cannot overwrite the state that was decided without it. It stops the program as soon as a heartbeat tells it the job is gone.

Jobs are not retried automatically. Make a program safe to run twice before you call `retry` on it.

## Job states

```
queued       waiting for a worker
running      claimed by a worker that is sending heartbeats
succeeded    the program exited with status 0
failed       non-zero exit, timeout, start failure, abandoned, or canceled
interrupted  the worker stopped sending heartbeats
```

## Looking after jobs

```
pgjobs list <queue> [--state <state>] [--limit <n>]
pgjobs show <job id>
pgjobs retry <job id>
pgjobs abandon <job id>
pgjobs cancel <job id>
pgjobs prune <queue> --days <n>
```

- `list` prints one JSON line per job, newest first, without the payload. `--limit` is 50 by default and at most 1000. `pgjobs list <queue> --state interrupted` finds the jobs that wait for a decision.
- `show` prints one job with its payload and every stored line.
- `retry` queues a failed or interrupted job again. `abandon` marks an interrupted job failed and releases its lock key.
- `cancel` marks a queued job failed with the error `canceled`. A running job cannot be canceled.
- `prune` deletes succeeded and failed jobs that finished more than the given number of days ago, with their output. Interrupted jobs are never pruned.
- `retry`, `abandon`, and `cancel` exit with status 1 when the job was not in a state they apply to.

## Running a worker

```
pgjobs work <queue> [--timeout <seconds>] [--stale <seconds>] -- <program> [args...]
```

- `--timeout` kills a program that runs longer, 600 seconds by default. The program runs in its own process group, and a timeout or a lost job kills the whole group, including processes the program started.
- `--stale` is how long a running job may go without a heartbeat before it counts as interrupted, 30 seconds by default. Workers send a heartbeat every third of this window.
- The program gets `PGJOBS_JOB_ID` and `PGJOBS_ATTEMPT` in its environment. Its standard error is discarded. At most 1000 lines of up to 8192 characters each are stored per attempt. A NUL character in a line is stored as U+FFFD, and a line the database refuses is dropped without failing the job.
- A waiting worker starts a job as soon as one is added, queued again, or its lock key is released. PostgreSQL `LISTEN` on the channel `pgjobs` wakes it, and it still checks the queue every second in case a notification is missed. This takes one extra database connection per worker, outside the pool.
- After SIGINT or SIGTERM the worker claims no new job and exits when the current one ends. Ctrl-C in the terminal reaches only the worker, not the running program.

## Library

The package is not published to npm. Import it from a checkout:

```js
import pg from 'pg';
import { createQueue, work } from './pgjobs/src/index.js';

const queue = createQueue(new pg.Pool({ connectionString: process.env.DATABASE_URL }));
await queue.migrate();
await queue.enqueue('mail', { to: 'someone@example.com' }, { dedupeKey: 'order-42' });
await work(queue, 'mail', { workerId: 'mailer-1', command: './send-mail' });
```

`examples/hostprobe.md` runs [hostprobe](https://github.com/bysonel/hostprobe) through the queue.

## Tests

```sh
docker compose up -d --wait
npm test
```

The tests use the PostgreSQL in `compose.yml`, which listens on 127.0.0.1:55455. Set `TEST_DATABASE_URL` to use another database. The tests empty the pgjobs tables.
