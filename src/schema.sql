create table if not exists pgjobs_jobs (
  id           uuid primary key default gen_random_uuid(),
  queue        text not null,
  payload      jsonb not null,
  dedupe_key   text,
  lock_key     text,
  state        text not null default 'queued'
               check (state in ('queued', 'running', 'succeeded', 'failed', 'interrupted')),
  attempts     integer not null default 0,
  worker_id    text,
  heartbeat_at timestamptz,
  exit_code    integer,
  error        text,
  created_at   timestamptz not null default now(),
  started_at   timestamptz,
  finished_at  timestamptz
);

-- The same request enqueued twice is one job.
create unique index if not exists pgjobs_jobs_dedupe
  on pgjobs_jobs (queue, dedupe_key) where dedupe_key is not null;

-- At most one job runs per lock key. claim() also checks this, but the index
-- is what holds when two workers claim at the same moment.
create unique index if not exists pgjobs_jobs_one_running_per_lock
  on pgjobs_jobs (queue, lock_key) where state = 'running' and lock_key is not null;

create index if not exists pgjobs_jobs_queued
  on pgjobs_jobs (queue, created_at, id) where state = 'queued';

create table if not exists pgjobs_events (
  job_id  uuid not null references pgjobs_jobs (id) on delete cascade,
  attempt integer not null,
  seq     integer not null,
  line    text not null,
  at      timestamptz not null default now(),
  primary key (job_id, attempt, seq)
);

create index if not exists pgjobs_jobs_by_queue
  on pgjobs_jobs (queue, created_at, id);
