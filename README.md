# pgjobs

Run a command for each JSON job in PostgreSQL. A scheduler can submit the same request twice, and two workers can compete for work on the same host. A dedupe key handles the first case. A lock key handles the second.

Use pgjobs for tasks such as deploying a release or probing a group of hosts, where repeating a half-finished command might cause trouble. If a worker disappears, the job waits for an operator to check what happened.

## Try it locally

Use Node.js 20 or later on Linux or macOS, with Docker Compose. The example starts a disposable PostgreSQL 16 database on port 55455. Run these commands in the checkout.

```sh
npm ci
docker compose up -d --wait
export DATABASE_URL=postgres://pgjobs:local-only@127.0.0.1:55455/pgjobs
bin/pgjobs.js migrate
bin/pgjobs.js enqueue demo --dedupe nightly --lock fleet-a --payload '{"host":"db-1"}'
bin/pgjobs.js enqueue demo --dedupe nightly --lock fleet-a --payload '{"host":"db-1"}'
bin/pgjobs.js work demo --once -- cat
bin/pgjobs.js list demo
```

On a fresh database, the two requests return the same ID. The first says `"created":true` and the second says `"created":false`. The list shows one succeeded job with one attempt. Use `bin/pgjobs.js show <job id>` to see the JSON that `cat` printed. Remove `--once` to keep the worker running.

The local database uses temporary storage. Stopping it discards the jobs. Use a separate persistent database for real workloads.

## Guarantees

- **One job per dedupe key.** Enqueueing again with the same queue and dedupe key returns the existing job instead of adding a second one, including when the calls race. Pruning the completed job frees its dedupe key.
- **One running job per lock key.** Within a queue, jobs with the same lock key run one after another, even with many workers. A partial unique index enforces this, so two workers claiming at the same moment cannot both win.
- **Interrupted jobs wait for a person.** A running job whose worker stops sending heartbeats becomes `interrupted`. It keeps its lock key and is not run again automatically, because nobody knows how far it got. `retry` queues it again and `abandon` releases the lock. Use `resolve` if you verified that the command took effect.
- **A late result is discarded.** A worker that lost its job, for example after a long network pause, cannot overwrite the state that was decided without it. It stops the program as soon as a heartbeat tells it the job is gone.

Jobs are not retried automatically. Make a program safe to run twice before you call `retry` on it.

## Job states

```
queued       waiting for a worker
running      claimed by a worker that is sending heartbeats
succeeded    the program exited with status 0 or an operator confirmed success
failed       non-zero exit, timeout, start failure, abandoned, or canceled
interrupted  the worker stopped sending heartbeats
```

## Looking after jobs

```
pgjobs list <queue> [--state <state>] [--limit <n>]
pgjobs show <job id>
pgjobs history <job id>
pgjobs retry <job id>
pgjobs abandon <job id>
pgjobs cancel <job id>
pgjobs resolve <job id> --if-attempt <n> --actor <name> --reason <text>
pgjobs prune <queue> --days <n>
```

- `list` prints one JSON line per job, newest first, without the payload. `--limit` is 50 by default and at most 1000. `pgjobs list <queue> --state interrupted` finds the jobs that wait for a decision.
- `show` prints one job with its payload and every stored line.
- `history` prints one JSON line per state change, oldest first. It includes the attempt, worker, outcome and any operator decision. Use `show` for the payload and program output. The library returns the same history with `await queue.history(id)`.
- `retry` queues a failed or interrupted job again. `abandon` marks an interrupted job failed and releases its lock key.
- `cancel` marks a queued job failed with the error `canceled`. A running job cannot be canceled.
- `prune` deletes succeeded and failed jobs that finished more than the given number of days ago, with their output and history. Interrupted jobs are never pruned.
- `resolve` marks an interrupted job as succeeded and releases the lock without running the command again. The exit code stays null because the worker never reported one.
- A decision exits with status 1 if the job is missing or the state or attempt no longer matches. Invalid arguments exit with status 2. Neither case adds a history entry.

## Running a worker

```
pgjobs work <queue> [--once] [--timeout <seconds>] [--stale <seconds>] -- <program> [args...]
```

- `--once` tries to claim one job. It exits with status 0 if no job was claimed or the command succeeded, and 1 if the command failed or lost ownership. Invalid arguments exit with status 2.
- `--timeout` kills a program that runs longer, 600 seconds by default. The program runs in its own process group, and a timeout or a lost job kills the whole group, including processes the program started.
- `--stale` is how long a running job may go without a heartbeat before it counts as interrupted, 30 seconds by default. Workers send a heartbeat every third of this window.
- The program gets `PGJOBS_JOB_ID` and `PGJOBS_ATTEMPT` in its environment. Its standard error is discarded. At most 1000 lines of up to 8192 characters each are stored per attempt. A NUL character in a line is stored as U+FFFD, and a line the database refuses is dropped without failing the job.
- A waiting worker starts a job as soon as one is added, queued again, or its lock key is released. PostgreSQL `LISTEN` on the channel `pgjobs` wakes it, and it still checks the queue every second in case a notification is missed. This takes one extra database connection per worker, outside the pool.
- On SIGINT or SIGTERM the worker lets the current program finish. A claim obtained during shutdown goes back to the queue without starting a program. Each claim consumes an attempt number, even when returned. Ctrl-C in the terminal reaches only the worker, not the running program.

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

## Recovery and upgrades

If a deploy stops halfway, check the target before choosing a command. A missed heartbeat can mean a network outage while the old process is still running. A stale worker cannot overwrite the next attempt in PostgreSQL. The queue cannot undo a change already made on the target.

1. Run `bin/pgjobs.js list deploy --state interrupted` and inspect the job with `show`.
2. Make sure the previous process has stopped. Check its output and the target's state.
3. Check `history` for the attempt number. If the target already has the expected release, record what you checked with `resolve`. If the result is uncertain, leave the job interrupted.

For example, if you verified that attempt 2 deployed the expected release, set `job` to the job ID and run the following commands.

```sh
bin/pgjobs.js history "$job"
bin/pgjobs.js resolve "$job" --if-attempt 2 --actor ops-1 --reason "Verified release 42 on the target"
bin/pgjobs.js history "$job"
```

Use `bin/pgjobs.js retry "$job" --if-state interrupted --if-attempt 2` if you know the command is safe to repeat. The state check prevents a retry after someone else has abandoned the same attempt. To close an interrupted job as failed, use `abandon`.

`resolve` requires all three options. For `retry`, `abandon` and `cancel`, you can supply `--if-attempt` and an optional pair of `--actor` and `--reason`. The actor is a label you supply. pgjobs does not authenticate it. Keep secrets out of the reason. The library accepts the same fields as options, for example `await queue.retry(id, { ifState: 'interrupted', ifAttempt: 2, actor: 'ops-1', reason: 'Target unchanged' })`.

PostgreSQL saves each state change and its history entry together. When you retry, pgjobs clears the previous outcome from the queued job. You can still find that outcome in its history.

### Upgrading to 0.2.0

To upgrade from 0.1.0, pause submissions and stop the old workers. Run `bin/pgjobs.js migrate` before you restart with the new code. Each existing job gets one `snapshot` entry at migration time. Earlier changes cannot be reconstructed. The new unique index covers running and interrupted jobs. Before migrating, check for multiple running or interrupted jobs that hold the same key in a queue. Resolve any conflicts first. Migration keeps the old running-only index on existing databases.

The CLI and `work()` pass the attempt number automatically. If you call the queue methods directly, pass the attempt returned by `claim` on every heartbeat and completion. Omitting it refers to attempt 1 only.

```js
const job = await queue.claim('deploy', workerId);
if (job) {
  const owned = await queue.heartbeat(job.id, workerId, job.attempt);
  if (owned) {
    const exitCode = await deploy(job.payload);
    await queue.finish(job.id, workerId, { exitCode }, job.attempt);
  }
}
```

For a long command, use `work()` to keep sending heartbeats. A false return from `heartbeat` or `finish` means the attempt no longer owns the job.

## Tests

```sh
docker compose up -d --wait
npm test
```

The tests use the PostgreSQL in `compose.yml`, which listens on 127.0.0.1:55455. Set `TEST_DATABASE_URL` to use another database. The tests empty the pgjobs tables. Use a dedicated test database.

[History tests](test/history.test.js) cover competing decisions and failed history writes. [Worker ownership tests](test/ownership.test.js) exercise delayed results, reused worker IDs and simultaneous claims. [CLI tests](test/cli.test.js) send SIGTERM while PostgreSQL blocks a query and while a child process is running.
