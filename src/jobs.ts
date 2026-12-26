import type { Db } from './db.ts'

export type NewJob = {
  queue: string; path: string; payload: string; key?: string; idempotency_key?: string
  run_at?: string; delay_s?: number; priority?: number; max_attempts?: number; timeout_s?: number
}
export type Lease = { id: number; attempt: number }
export type Claimed = Lease & {
  app_id: number; queue: string; key: string; path: string; payload: string | null; timeout_s: number; base_url: string; secret: string
}

const MAX_QUEUES = 200 // per app; a queue name built from data by mistake would slow every claim
const FREE_REPEATS = 50 // retry_after answers and lost leases that do not use up an attempt
const JOB = `j.id, q.name AS queue, nullif(j.key, '') AS key, j.state, j.path, j.priority, j.attempt, j.failures, j.deferrals,
  j.cancel_requested, j.run_at, j.created_at, j.started_at, j.finished_at, j.last_error`

export class Refused extends Error {
  status: number
  constructor(status: number, message: string) { super(message); this.status = status }
}

/** The ids of these queues. Queues that do not exist yet are made with the default settings. */
export async function queueIds(db: Db, app: number, names: string[]): Promise<Map<string, number>> {
  const read = () => db.query('SELECT id, name FROM queues WHERE app_id = $1', [app])
  let rows = await read()
  const missing = [...new Set(names)].filter((n) => !rows.some((r) => r.name === n))
  if (missing.length) {
    // Checked before the insert, without a lock: calls at the same moment can pass the limit by a few. That is harmless.
    if (rows.length + missing.length > MAX_QUEUES) throw new Refused(400, `an app can have at most ${MAX_QUEUES} queues`)
    await db.query('INSERT INTO queues (app_id, name) SELECT $1, unnest($2::text[]) ON CONFLICT DO NOTHING', [app, missing])
    rows = await read()
  }
  return new Map(rows.map((r) => [r.name, r.id]))
}

/** All or nothing: it is one statement. Same order out as in. */
export async function enqueue(db: Db, app: number, jobs: NewJob[]): Promise<{ id: number; created: boolean }[]> {
  const queues = await queueIds(db, app, jobs.map((j) => j.queue))
  const input = jobs.map((j, n) => ({ ...j, n, queue_id: queues.get(j.queue) }))
  const rows = await db.query(`
    WITH input AS MATERIALIZED (
      SELECT nextval(pg_get_serial_sequence('jobs', 'id')) AS id, x.* FROM (
        SELECT * FROM json_to_recordset($1::json) AS x(n int, queue_id bigint, key text, path text, payload text, idempotency_key text,
          priority int, max_attempts int, timeout_s int, run_at timestamptz, delay_s float8) ORDER BY n
      ) x
    ), added AS (
      INSERT INTO jobs (id, queue_id, key, path, payload, idempotency_key, priority, max_attempts, timeout_s, run_at)
        SELECT id, queue_id, coalesce(key, ''), path, payload, idempotency_key, coalesce(priority, 0), max_attempts, timeout_s,
          greatest(now(), coalesce(run_at, now() + make_interval(secs => delay_s))) FROM input
        ON CONFLICT DO NOTHING RETURNING id
    )
    SELECT i.id, a.id IS NOT NULL AS created FROM input i LEFT JOIN added a ON a.id = i.id ORDER BY i.n`, [JSON.stringify(input)])
  const known = input.filter((_, n) => !rows[n].created)
  if (known.length) {
    const found = await db.query(`SELECT j.id, x.n FROM json_to_recordset($1::json) AS x(n int, queue_id bigint, idempotency_key text)
      JOIN jobs j ON j.queue_id = x.queue_id AND j.idempotency_key = x.idempotency_key`,
      [JSON.stringify(known.map(({ n, queue_id, idempotency_key }) => ({ n, queue_id, idempotency_key })))])
    for (const f of found) rows[f.n].id = f.id
    // The job that had the key was deleted just now (it was finished long ago): add these again.
    const gone = known.filter((k) => !found.some((f) => f.n === k.n))
    if (gone.length) (await enqueue(db, app, gone.map((k) => jobs[k.n]))).forEach((r, i) => { rows[gone[i].n] = r })
  }
  return rows as any
}

/** `mine`: how many jobs this worker runs now, by app id. No app gets above `perApp`. */
export const claim = (db: Db, worker: string, slots: number, perApp: number, mine: Record<number, number>, leaseS: number) =>
  db.query<Claimed>('SELECT * FROM claim_jobs($1, $2, $3, $4, $5)', [worker, slots, perApp, JSON.stringify(mine), leaseS])

/** For a claimed job that came without its payload, because it is big. */
export const loadPayload = async (db: Db, lease: Lease): Promise<string> =>
  (await db.query(`SELECT payload FROM jobs WHERE id = $1 AND attempt = $2 AND state = 'running'`, [lease.id, lease.attempt]))[0].payload

const LEASES = 'unnest($1::bigint[], $2::int[]) AS u(id, attempt)'
const split = (leases: Lease[]) => [leases.map((l) => l.id), leases.map((l) => l.attempt)]

/** Returns the leases that are still ours. */
export const renew = (db: Db, leases: Lease[], leaseS: number) =>
  db.query<Lease>(`UPDATE jobs j SET lease_until = now() + make_interval(secs => $3) FROM ${LEASES}
    WHERE j.id = u.id AND j.attempt = u.attempt AND j.state = 'running' RETURNING j.id, j.attempt`, [...split(leases), leaseS])

export const finish = (db: Db, lease: Lease) =>
  db.query(`UPDATE jobs SET state = 'done', finished_at = now(), lease_until = NULL, last_error = NULL
    WHERE id = $1 AND attempt = $2 AND state = 'running' RETURNING id`, [lease.id, lease.attempt])

/**
 * The job did not get done: back in line, or dead. `free` does not use up an attempt, until it was free
 * FREE_REPEATS times; `unsent` never does, for a job that did not leave our side. Without `delayS` it waits 1, 3, 9, 27... times backoffS, at most an hour.
 */
export const giveBack = (db: Db, leases: Lease[], o: { error: string; free?: boolean; unsent?: boolean; delayS?: number; backoffS: number; expiredOnly?: boolean }) =>
  db.query<{ id: number; queue: string; state: string }>(`
    WITH x AS MATERIALIZED (
      SELECT j.id, q.name, b.burn, j.failures, CASE WHEN j.cancel_requested THEN 'cancelled'
        WHEN b.burn AND j.failures + 1 >= coalesce(j.max_attempts, q.max_attempts) THEN 'dead' ELSE 'waiting' END AS state
      FROM ${LEASES} JOIN jobs j ON j.id = u.id AND j.attempt = u.attempt JOIN queues q ON q.id = j.queue_id
        CROSS JOIN LATERAL (SELECT NOT ($8 OR $3 AND j.deferrals < ${FREE_REPEATS}) AS burn) b
      WHERE j.state = 'running' AND (NOT $7 OR j.lease_until < now())
      ORDER BY j.id FOR UPDATE OF j
    )
    UPDATE jobs j SET state = x.state, last_error = $4, worker = NULL, lease_until = NULL,
      failures = j.failures + x.burn::int, deferrals = j.deferrals + (NOT x.burn AND NOT $8)::int,
      run_at = now() + make_interval(secs => coalesce($5, least(3600, $6 * 3 ^ least(x.failures, 20)) * (0.75 + random() / 2))),
      finished_at = CASE WHEN x.state <> 'waiting' THEN now() END
    FROM x WHERE j.id = x.id RETURNING j.id, x.name AS queue, j.state`,
    [...split(leases), !!o.free, o.error, o.delayS ?? null, o.backoffS, !!o.expiredOnly, !!o.unsent])

/** Leases nobody renewed: their worker is gone. */
export async function reap(db: Db, backoffS: number) {
  const lost = await db.query<Lease>(`SELECT id, attempt FROM jobs WHERE state = 'running' AND lease_until < now() LIMIT 1000`)
  if (!lost.length) return []
  return giveBack(db, lost, { error: 'the worker stopped before the job was finished', free: true, delayS: 0, backoffS, expiredOnly: true })
}

/** In small batches, so it never holds many rows. Dead jobs stay longer: someone may want to retry them. */
export async function cleanup(db: Db, batch = 1000, rounds = 20) {
  let total = 0
  for (const [state, days] of [['done', 7], ['cancelled', 7], ['dead', 30]] as const) {
    for (let i = 0; i < rounds; i++) {
      const gone = await db.query(`DELETE FROM jobs WHERE id = ANY (ARRAY(SELECT id FROM jobs
        WHERE state = $1 AND finished_at < now() - make_interval(days => $2) ORDER BY finished_at LIMIT $3 FOR UPDATE SKIP LOCKED)) RETURNING id`, [state, days, batch])
      total += gone.length
      if (gone.length < batch) break
    }
  }
  return total
}

const STATES = ['waiting', 'running', 'done', 'dead', 'cancelled']

export async function getJob(db: Db, app: number, id: number) {
  const [job] = await db.query(`SELECT ${JOB}, j.payload FROM jobs j JOIN queues q ON q.id = j.queue_id WHERE j.id = $1 AND q.app_id = $2`, [id, app])
  if (!job) throw new Refused(404, 'no such job')
  return job
}

/** Newest first. `before` is the last id of the page above. */
export function listJobs(db: Db, app: number, f: { queue: string; state?: string; key?: string; before?: number; limit: number }) {
  if (f.state && !STATES.includes(f.state)) throw new Refused(400, 'state must be one of ' + STATES.join(', '))
  return db.query(`SELECT ${JOB} FROM queues q CROSS JOIN unnest($3::text[]) AS s(state) CROSS JOIN LATERAL (
      SELECT * FROM jobs i WHERE i.queue_id + 0 = q.id AND i.state = s.state AND i.id < $5 AND ($4::text IS NULL OR i.key = $4)
      ORDER BY i.id DESC LIMIT $6) j
    WHERE q.app_id = $1 AND q.name = $2 ORDER BY j.id DESC LIMIT $6`,
    [app, f.queue, f.state ? [f.state] : STATES, f.key ?? null, f.before ?? Number.MAX_SAFE_INTEGER, f.limit])
}

/** By hand. `app` null: from the status page. */
export async function retry(db: Db, app: number | null, id: number) {
  const [job] = await db.query(`UPDATE jobs j SET state = 'waiting', run_at = now(), finished_at = NULL, failures = 0, deferrals = 0, cancel_requested = false
    FROM queues q WHERE j.id = $1 AND q.id = j.queue_id AND ($2::bigint IS NULL OR q.app_id = $2) AND j.state IN ('dead', 'cancelled') RETURNING j.id, j.state`, [id, app])
  if (job) return job
  if (app !== null) await getJob(db, app, id)
  throw new Refused(409, 'only a dead or cancelled job can be retried')
}

// A waiting job is cancelled at once. A running one cannot be called back from the handler: it may finish,
// but it is not tried again.
const CANCEL = `UPDATE jobs j SET cancel_requested = true,
  state = CASE j.state WHEN 'waiting' THEN 'cancelled' ELSE j.state END,
  finished_at = CASE j.state WHEN 'waiting' THEN now() END`

export async function cancel(db: Db, app: number, id: number) {
  const [job] = await db.query(`${CANCEL} FROM queues q WHERE j.id = $1 AND q.id = j.queue_id AND q.app_id = $2
    AND j.state IN ('waiting', 'running') RETURNING j.id, j.state, j.cancel_requested`, [id, app])
  if (job) return job
  await getJob(db, app, id)
  throw new Refused(409, 'the job is already finished')
}

/** Every job of one customer in one queue. */
export async function cancelKey(db: Db, app: number, queue: string, key: string) {
  const [q] = await db.query('SELECT id FROM queues WHERE app_id = $1 AND name = $2', [app, queue])
  const count = { cancelled: 0, running: 0 }
  for (let rows = [], more = !!q; more; more = rows.length > 0) {
    rows = await db.query(`${CANCEL} WHERE j.id = ANY (ARRAY(
        (SELECT id FROM jobs WHERE queue_id = $1 AND key = $2 AND state = 'waiting' LIMIT 2000)
        UNION ALL (SELECT id FROM jobs WHERE queue_id = $1 AND key = $2 AND state = 'running' AND NOT cancel_requested)))
      AND j.state IN ('waiting', 'running') RETURNING j.state`, [q.id, key])
    for (const r of rows) count[r.state as 'cancelled' | 'running']++
  }
  return count
}

/** One row per queue. `app` null: all apps. */
export const stats = (db: Db, app: number | null) => db.query(`
  WITH w AS (SELECT queue_id, count(*) AS waiting, count(*) FILTER (WHERE run_at <= now()) AS due, min(run_at) AS oldest FROM jobs WHERE state = 'waiting' GROUP BY 1),
    r AS (SELECT queue_id, count(*) AS running FROM jobs WHERE state = 'running' GROUP BY 1),
    h AS (SELECT queue_id, count(*) FILTER (WHERE state = 'done') AS done, count(*) FILTER (WHERE state = 'dead') AS dead
      FROM jobs WHERE state IN ('done', 'dead') AND finished_at > now() - interval '1 hour' GROUP BY 1),
    d AS (SELECT queue_id, count(*) AS dead FROM jobs WHERE state = 'dead' AND finished_at IS NOT NULL GROUP BY 1)
  SELECT a.name AS app, q.name AS queue, q.paused, coalesce(w.waiting, 0) AS waiting, coalesce(w.due, 0) AS due, coalesce(r.running, 0) AS running,
    greatest(0, round(extract(epoch FROM now() - w.oldest)))::int AS oldest_wait_s,
    coalesce(h.done, 0) AS done_last_hour, coalesce(h.dead, 0) AS dead_last_hour, coalesce(d.dead, 0) AS dead,
    q.concurrency, q.per_key_concurrency, q.rate_limit, q.rate_period_s, q.max_attempts, q.timeout_s
  FROM queues q JOIN apps a ON a.id = q.app_id LEFT JOIN w ON w.queue_id = q.id LEFT JOIN r ON r.queue_id = q.id
    LEFT JOIN h ON h.queue_id = q.id LEFT JOIN d ON d.queue_id = q.id
  WHERE $1::bigint IS NULL OR a.id = $1 ORDER BY 1, 2`, [app])
