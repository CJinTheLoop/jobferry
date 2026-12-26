![Jobferry: background jobs over plain HTTP, the free, self-hosted alternative to Inngest](docs/banner.png)

# Jobferry

A free, self-hosted alternative to Inngest for background jobs. Your app sends a job over HTTP, and Jobferry POSTs it back to your app, signed, when it is its turn. It takes care of retries, rate limits, schedules and fairness between your customers.

One Node process and one Postgres. No SDK: it works with any language that can answer an HTTP request.

- **Retries** with growing waits, and a "dead" list you can run again
- **Limits** on how many jobs run at once and how many start per minute, per queue and per customer
- **Fair turns:** one customer with 10,000 jobs does not hold back one with a single job
- **Schedules** (cron) with time zones and daylight saving
- **Delayed jobs,** priorities and idempotency keys
- **Survives crashes:** 100,000 jobs with two `kill -9` on the way, 0 lost ([load test](docs/load-test.md))
- **Small:** about 105 MB of memory at full load, about 2,200 jobs a second on two CPU cores

## Is it for you?

| | Jobferry | Inngest |
|---|---|---|
| Price | Free, you run it | Hosted with paid plans, or run it yourself |
| License | MIT | SSPL, each version turns into Apache 2.0 later |
| Your code | A normal HTTP route, any language | Functions written with its SDK |
| Retries, limits, schedules | Yes | Yes |
| Multi-step workflows | No, one job is one request. Send the next job from your handler | Yes |
| Events that start several functions, waiting for an event | No | Yes |
| Dashboard | One simple status page | Full dashboard with traces |

If you need long workflows with many steps, use Inngest. If you need "run this later, not too many at once, and try again when it fails", Jobferry does that with much less to run.

Jobferry is an independent project. It is not made by, or connected to, Inngest, Inc. It is not a drop-in replacement: the API is its own.

## Quick start

You need Docker with Compose.

**1. Start it**

```sh
git clone https://github.com/CJinTheLoop/jobferry.git && cd jobferry
echo "POSTGRES_PASSWORD=$(openssl rand -hex 32)" > .env
echo "STATUS_PASSWORD=$(openssl rand -hex 16)" >> .env
docker compose up -d --build --wait
curl http://127.0.0.1:8080/health
```

**2. Register your app.** This prints an API key and a signing secret, one time only. Save both.

```sh
docker compose exec jobferry node src/cli.ts add myapp http://host.docker.internal:8000
```

The address is where Jobferry calls your app. `host.docker.internal` is an app on the same computer, outside Docker; on Linux that app must listen on `0.0.0.0`, not only on `127.0.0.1`. For an app in another container, see [Apps in other containers](#apps-in-other-containers).

**3. Run a handler.** The examples check the signature, answer "busy" correctly and handle a job that comes twice:

- [examples/handler.ts](examples/handler.ts): plain Node 24, no packages
- [examples/handler.py](examples/handler.py): FastAPI (the command to start it is at the top of the file)

```sh
QUEUE_SECRET=sqs_... PORT=8000 node examples/handler.ts
```

**4. Send a job**

```sh
export QUEUE_KEY=sq_...
curl http://127.0.0.1:8080/v1/jobs -H "Authorization: Bearer $QUEUE_KEY" \
  -d '{"queue": "ai-scoring", "path": "/queue/score", "key": "customer-42", "payload": {"doc_id": 7}, "idempotency_key": "score-7"}'
```

Your handler prints the job. Set `key` to the customer the job is for: customers take turns.

**5. Set limits,** for example every time your app starts. Only the fields you send change.

```sh
curl -X PUT http://127.0.0.1:8080/v1/queues/ai-scoring -H "Authorization: Bearer $QUEUE_KEY" \
  -d '{"concurrency": 2, "rate_limit": 5, "rate_period_s": 60}'
```

**6. Add a schedule**

```sh
curl -X PUT http://127.0.0.1:8080/v1/schedules/morning -H "Authorization: Bearer $QUEUE_KEY" \
  -d '{"cron": "0 7 * * *", "timezone": "Europe/London", "queue": "ai-scoring", "path": "/queue/score"}'
```

**7. Look at it.** Open http://127.0.0.1:8080/ and sign in with any user name and your `STATUS_PASSWORD`.

## Writing a handler

Your route gets a POST with `{"id", "queue", "key", "attempt", "payload"}`.

- **Check the signature first.** `X-Queue-Signature` is the HMAC-SHA256, in hex, of `X-Queue-Timestamp` + `.` + the path + `.` + the raw body, made with your signing secret. Refuse timestamps older than 5 minutes. The path is the one Jobferry called, so a proxy that changes the path in between breaks the check.
- **Answer 2xx when the work is done.** Anything else, or no answer in time, is a failed attempt and is tried again.
- **Answer 429 or 503 with `{"retry_after_s": 20}`** to wait that long without using up an attempt (1 second to 24 hours, 50 times for each job).
- **The same job can come twice,** for example after a crash. The `id` stays the same: remember it, or make the work safe to repeat.
- **Give the work its own time limit,** below the job's `timeout_s`. After a timeout Jobferry tries again, while your old request may still be running.

## API

Every call except `/health` needs `Authorization: Bearer <API key>`. An app sees only its own jobs. Errors are `{"error": "..."}`, and a field it does not know is refused.

| Call | What it does |
|---|---|
| `POST /v1/jobs` | Adds one job, or an array of up to 1,000 (all or nothing) |
| `GET /v1/jobs/:id` | One job, with its payload, state and last error |
| `GET /v1/jobs?queue=&state=&key=&limit=&before=` | `queue` is needed. Newest first, up to 100. Next page: `before` = the `next_before` you got |
| `POST /v1/jobs/:id/cancel` | Cancels a waiting job. A running one may finish, but is not tried again |
| `POST /v1/jobs/cancel` with `{queue, key}` | The same for all jobs of one customer in one queue |
| `POST /v1/jobs/:id/retry` | Runs a dead or cancelled job again |
| `PUT /v1/queues/:name` | Changes the settings of a queue |
| `PUT /v1/schedules/:name` | `{cron, timezone, queue, path, payload?}`. At most 200 per app |
| `GET /v1/schedules`, `DELETE /v1/schedules/:name` | Lists or removes schedules |
| `GET /v1/stats` | Waiting, running, oldest wait, done and dead for each queue |
| `GET /health` | 200 when it works |

**Job:** `queue` and `path` are needed.

| Field | Meaning |
|---|---|
| `path` | Added to the app's base URL. Letters, digits and `. _ ~ -` between slashes |
| `payload` | Any JSON, up to 256 KB. Better: send an id and let the handler read the data |
| `key` | The customer, up to 200 characters |
| `idempotency_key` | The same key in the same queue gives back the first job (`"created": false`) and adds nothing. Works as long as that job is kept |
| `run_at` or `delay_s` | Not before this time, at most a year ahead |
| `priority` | -1, 0 or 1. Orders the jobs of one customer, not customers against each other |
| `max_attempts`, `timeout_s` | Instead of the queue's own |

**Queue:** made by the first job or `PUT`.

| Field | Default | |
|---|---|---|
| `concurrency` | 10 | Running at once |
| `per_key_concurrency` | none | Running at once for one customer |
| `rate_limit`, `rate_period_s` | none, 60 | Starts in any period of that length, all customers together |
| `max_attempts` | 5 | Then the job is `dead` |
| `timeout_s` | 60 | Up to 3600 |
| `paused` | false | Running jobs finish, no new ones start |

A failed job waits about 10 s, 30 s, 90 s and so on, at most about an hour. Finished and cancelled jobs are deleted after 7 days, dead ones after 30.

**Schedules** use five number fields and a time zone name such as `Europe/London`. If Jobferry was down when several runs were due, the job runs once, not once for each. A time skipped by the clock change runs an hour later, and one that comes twice runs once.

## Running it for real

### Apps in other containers

Put Jobferry and your app on one Docker network. Make the network once with `docker network create apps`, add your app's container to it, and save this as `docker-compose.override.yml` next to `docker-compose.yml`:

```yaml
services:
  jobferry:
    networks: [apps]
networks:
  apps: { external: true }
```

Your app then calls `http://jobferry:8080`, and you register it by its own container name, such as `http://myapp:8000`.

### Keep it private

With Docker Compose, Jobferry is reachable on `127.0.0.1` only. (Started with `npm start` it listens on every network address, so put a firewall in front.) Leave it that way: only your own apps need it. It speaks plain HTTP, so if an app on another machine must reach it, use a private network or a proxy with HTTPS. Whoever can register apps decides which addresses it calls, and that is only possible with a shell in the container.

### Apps and keys

```sh
docker compose exec jobferry node src/cli.ts list
docker compose exec jobferry node src/cli.ts url myapp http://new-address:8000
docker compose exec jobferry node src/cli.ts rotate myapp     # new key and secret, the old ones stop at once
```

### Settings

`DATABASE_URL` and `STATUS_PASSWORD` (16 characters or more) are needed. The rest have defaults. To change one with Docker Compose, add it under `environment` in `docker-compose.yml`; `.env` only fills in the two passwords:

| Variable | Default | |
|---|---|---|
| `PORT` | 8080 | |
| `SLOTS` | 100 | Jobs one copy runs at once |
| `LEASE_S` | 30 | How long a crashed copy's jobs wait before another takes them |
| `BACKOFF_S` | 10 | The first wait after a failed attempt |
| `BODY_S` | 30 | Time to receive a request |
| `SEND_S` | 20 | Time for your handler to take in a payload over 16 KB |
| `SHUTDOWN_GRACE_S` | 20 | Time for running jobs to finish at a restart |

### More copies, updates and backups

Several copies can share one Postgres. Update with `git pull && docker compose up -d --build`; running jobs are handed back, and the database is updated at start. Everything is in Postgres, so back that up:

```sh
docker compose exec -T jobferry-db pg_dump -U queue queue > jobferry.sql
```

## Good to know

- A request that adds jobs is at most 1 MB, any other 64 KB (a schedule's payload too).
- Send the body with a `Content-Length`; a chunked one gets 411. A JSON string sent with `fetch`, `requests` or `httpx` has it.
- A body may have at most 50,000 commas and brackets, those inside texts included. More gets 400: send it in smaller parts.
- **503 with `Retry-After` means wait and send it again.** An app has 4 requests at work and 200 in line, one request over 64 KB at work, and 8 MB of bodies on their way in (32 MB for all apps together). "Too many requests at once" added nothing. After "the database is too busy" the jobs may have been added: an `idempotency_key` makes sending again safe.
- An upload that is refused halfway can show up as a closed connection instead of a 503. Treat it the same.
- One app runs at most half of a copy's slots at once (50 of 100), whatever its queues allow together.
- Requests are counted when they leave Jobferry. Set `rate_limit` slightly below the provider's limit, because network delay can push two periods together.
- After a hard crash (`kill -9`, power cut) the jobs that were running count towards the limits until their lease ends, up to 30 seconds. An ordinary restart does not have this.

## Develop

Node 24 or newer, and Postgres 16 binaries (`initdb` and `postgres`). The tests start their own temporary Postgres.

```sh
npm ci
export PG_BIN=/usr/lib/postgresql/16/bin   # the folder with initdb, if it is not on the PATH
npm test
npm run typecheck
```

`npm run load` repeats the [load test](docs/load-test.md) (Linux only).

## License

[MIT](LICENSE)
