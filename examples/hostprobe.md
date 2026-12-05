# Running hostprobe through the queue

Each job is one hostprobe request. The lock key keeps two probes of the same group of hosts from running at once, and the dedupe key makes a scheduler that fires twice add only one job.

```sh
export DATABASE_URL=postgres://user:password@localhost/app
bin/pgjobs.js migrate

bin/pgjobs.js enqueue probes \
  --dedupe "fleet-a-$(date +%F)" \
  --lock fleet-a \
  --payload "$(cat request.json)"

bin/pgjobs.js work probes --timeout 120 -- /usr/local/bin/hostprobe
```

hostprobe exits with 1 when any host or probe failed, so such a job ends as `failed`. Its events are still stored:

```sh
bin/pgjobs.js show <job id>
```
