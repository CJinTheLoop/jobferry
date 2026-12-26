# Load test

Run on 2026-12-26 with `npm run load` (`load/load.ts`). Every part checks its promise and stops with an error if it does not hold. All parts passed. After the limits for one app were added, all parts but `customers` ran again: claim times were the same, the speed was 5 to 10% lower in that one run (2,091 jobs a second, 0 lost, 38 delivered more than once; 2,482 with 500,000 waiting). The tables below are from the first run, except Large payloads.

## Setup

- The service copies and Postgres together were held to **two CPU cores** of a desktop computer, faster than a typical server core. The test's own app and callers ran on other cores.
- Postgres 16.2, `shared_buffers=96MB work_mem=4MB maintenance_work_mem=32MB max_wal_size=512MB`, `synchronous_commit` on. The same settings are in `docker-compose.yml`.
- Node 24.18 with `--max-semi-space-size=1 --max-old-space-size=64`, the same flags as in the `Dockerfile`.
- `LEASE_S=10` and `BACKOFF_S=1` (production: 30 and 10), so a killed copy's jobs come back within the test.
- Process memory is the highest resident size (`VmHWM`). Postgres memory is the proportional size (Pss) over all its processes, sampled once a second.

## 100,000 jobs, two copies, kill -9 twice

Half the jobs belong to one customer, the rest to 50. The handler takes 5 ms. One copy is killed at 30% and one at 60%, each time the one with the most running jobs.

| | |
|---|---|
| Enqueued per second (batches of 1,000, 4 callers) | 53,538 |
| Finished per second, kills included | 2,206 |
| Done / lost | 100,000 / 0 |
| Delivered more than once (their copy was killed) | 44 |
| One lease delivered twice / one job running twice at once | 0 / 0 |
| Most at once (limit 100) | 100 |
| Peak memory of each of the four processes | 102 to 105 MB |
| Peak memory of Postgres | 161 MB |

## One greedy customer against 50 small ones

One customer has 20,000 jobs waiting, then 50 customers add 20 each. 20 at once, 50 ms a job.

| | |
|---|---|
| All 1,000 small jobs had started after | 2.8 s |
| First in, first out would have taken | 48 s |
| Jobs of the greedy customer started meanwhile | 26 |
| Index entries read for each job started | 34 |

## Rate limit 50 per 5 s, two copies, 400 jobs

| | |
|---|---|
| Time taken (the limit allows no less than 35 s) | 35.5 s |
| Most in any 5 s, as the app saw it | 50 |

## Large payloads

2,001 jobs of 250 KB each, 20 callers at once, one copy: the process peaked at **152 to 159 MB** over 13 runs, Postgres at about 90 MB. This was the worst case found in the load test. After the review fixes, uploads made to use as much memory as they can (600 at once from 6 apps, 256 MB limit in force) peaked at **186 MB**; the numbers on this page are from before those fixes. The callers were told to come back (503) about 240 times a run, and every job arrived. Before the line for large requests got its limit the peak was 145 MB: a refused request has been read already, and is sent again.

## Claim time against the backlog

Execution time of `claim_jobs` from `EXPLAIN (ANALYZE, BUFFERS)`, 100 runs each, in ms (median / 95% / worst), and the 8 KB pages it touched.

51 customers, half of the jobs belong to one of them:

| Waiting | Claim 1 | Pages | Claim 50 | Pages |
|---|---|---|---|---|
| 1,000 | 0.55 / 0.71 / 2.47 | 70 | 1.28 / 1.58 / 1.76 | 2,323 |
| 100,000 | 0.56 / 0.71 / 1.59 | 76 | 1.72 / 2.00 / 2.26 | 2,555 |
| 500,000 | 0.66 / 0.85 / 3.18 | 81 | 1.97 / 2.55 / 2.83 | 2,694 |

100,000 customers:

| Waiting | Claim 1 | Pages | Claim 50 | Pages |
|---|---|---|---|---|
| 1,000 | 0.63 / 0.87 / 2.78 | 71 | 1.14 / 1.84 / 2.39 | 1,944 |
| 100,000 | 0.64 / 0.81 / 1.74 | 71 | 1.37 / 1.79 / 3.84 | 2,370 |
| 500,000 | 0.29 / 0.39 / 1.57 | 80 | 1.74 / 2.15 / 5.31 | 3,182 |

The claim grows a little (deeper indexes), not with the backlog. With 500,000 waiting, two copies finished 2,755 and 2,832 jobs a second, and Postgres peaked at 199 and 213 MB. `GET /v1/stats` took 124 and 117 ms there: it counts the waiting jobs, so it does grow with the backlog. Do not poll it every second.

## What this does not show

- It ran on a desktop, not on a rented server, and not in the containers. Expect fewer jobs a second there.
- The memory limits in `docker-compose.yml` (256 MB and 512 MB) were not in force. The peaks are well under them, but a container also counts the file cache.
- The handler was on the same machine. Real handlers take seconds, so the limits of the queues set the pace, not this service.
- One run of a few minutes. Days of running, and the size of the tables after weeks, are not measured.

## Repeat it

```sh
export PG_BIN=<folder with initdb and postgres>   # not needed when they are on the PATH
export PG_OPTS="-c shared_buffers=96MB -c work_mem=4MB -c maintenance_work_mem=32MB -c max_wal_size=512MB"
export COPY_ENV='{"NODE_OPTIONS":"--max-semi-space-size=1 --max-old-space-size=64"}'
nice -n 10 npm run load                 # everything, a few minutes
JOBS=20000 npm run load jobs fair       # parts: jobs fair rate big backlog customers
```

`CORES=2,3` moves the service and Postgres to other cores (default `0,1`). Linux only: it uses `taskset` and `/proc`.
