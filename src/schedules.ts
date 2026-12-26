import { nextRun } from './cron.ts'
import { log, type Db } from './db.ts'
import { enqueue, queueIds, Refused } from './jobs.ts'

export type Schedule = { cron: string; timezone: string; queue: string; path: string; payload: string }
const MAX_SCHEDULES = 200 // per app

export async function putSchedule(db: Db, app: number, name: string, s: Schedule) {
  let next: Date
  try { next = nextRun(s.cron, s.timezone, new Date()) } catch (e: any) { throw new Refused(400, e.message) }
  await queueIds(db, app, [s.queue]) // refuse a 201st queue now, not at the first run
  // Checked without a lock, like the queues: calls at the same moment can pass the limit by a few.
  const [{ full }] = await db.query('SELECT count(*) >= $3 AND NOT coalesce(bool_or(name = $2), false) AS full FROM schedules WHERE app_id = $1', [app, name, MAX_SCHEDULES])
  if (full) throw new Refused(400, `an app can have at most ${MAX_SCHEDULES} schedules`)
  // Apps send their schedules at every start. An unchanged one keeps its next run, or a run that was
  // missed while things were down would be forgotten here.
  const [row] = await db.query(`INSERT INTO schedules AS s (app_id, name, cron, timezone, queue, path, payload, next_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (app_id, name) DO UPDATE SET cron = excluded.cron, timezone = excluded.timezone, queue = excluded.queue, path = excluded.path, payload = excluded.payload,
      next_at = CASE WHEN (s.cron, s.timezone) = (excluded.cron, excluded.timezone) THEN s.next_at ELSE excluded.next_at END
    RETURNING name, cron, timezone, queue, path, next_at`, [app, name, s.cron, s.timezone, s.queue, s.path, s.payload, next])
  return row
}

/** Runs what is due, once each, however long ago it was due. */
export async function runSchedules(db: Db, now = new Date()) {
  // Names first, then one payload at a time: together the payloads can be larger than the memory.
  const due = await db.query('SELECT app_id, name FROM schedules WHERE next_at <= $1 ORDER BY next_at', [now])
  for (const d of due) {
    try {
      const [s] = await db.query('SELECT *, next_at::text AS tick FROM schedules WHERE app_id = $1 AND name = $2 AND next_at <= $3', [d.app_id, d.name, now])
      if (!s) continue // another copy ran it, or it was removed
      // The tick in the idempotency key makes a second copy of the service, or a crash between the two
      // statements, end in one job.
      await enqueue(db, s.app_id, [{ queue: s.queue, path: s.path, payload: s.payload, idempotency_key: `schedule:${s.name}:${s.tick}` }])
      await db.query('UPDATE schedules SET next_at = $4 WHERE app_id = $1 AND name = $2 AND next_at::text = $3',
        [s.app_id, s.name, s.tick, nextRun(s.cron, s.timezone, now)])
    } catch (e: any) { log(`schedule ${d.name} failed: ${e.message}`) }
  }
  return due.length
}
