import { createHash } from 'node:crypto'
import http from 'node:http'
import { log, type Db } from './db.ts'
import * as jobs from './jobs.ts'
import { Refused, type NewJob } from './jobs.ts'
import { putSchedule } from './schedules.ts'
import { targetUrl } from './target.ts'
import { gate } from './gate.ts'

const MAX_BODY = 1024 * 1024
const BIG_BODY = 64 * 1024
// A body takes about ten times its size while it is read and stored, so two big ones at a time, of two apps:
// one app's slow insert does not hold up the others. Only adding jobs may send one. An app gets ten places in
// line; past that, or after 10 s, it is told to come back.
const bigBody = gate(2, 1, 10_000, 10)
// Less than half of the API's database connections, so one app cannot take them all. Taken before the body is
// parsed: what waits in line is only the bytes, and those are counted below.
const request = gate(Infinity, 4, 10_000, 200)
// Bodies in memory, counted as they arrive: a body in line, or one that never ends, takes memory too.
const APP_BYTES = 8 * 1024 * 1024
const ALL_BYTES = 32 * 1024 * 1024
const appBytes = new Map<number, number>()
let allBytes = 0
// A parsed [{},{},{}] takes about fifty times its text: 750 KB of it ends a process with a 64 MB heap.
const MAX_PARTS = 50_000
const MAX_PAYLOAD = 256 * 1024
const MAX_BATCH = 1000
const NAME = /^[A-Za-z0-9._:-]{1,100}$/
const YEAR_S = 31_536_000

export const hashKey = (key: string) => createHash('sha256').update(key).digest('hex')

export async function readBody(req: http.IncomingMessage, max: number, arrived = (_bytes: number) => {}): Promise<Buffer> {
  const chunks: Buffer[] = []
  let size = 0
  // Not destroyed when we stop early: the connection still has to carry the answer.
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    if ((size += chunk.length) > max) throw new Refused(413, `the request is larger than ${max} bytes`)
    arrived(chunk.length + 200) // what a piece costs by itself: a body sent byte by byte takes far more than its size
    chunks.push(chunk)
  }
  return Buffer.concat(chunks)
}

// --- What an app may send ---------------------------------------------------------------------------

type Obj = Record<string, any>
type Check = (value: any, field: string) => any
const bad = (message: string) => { throw new Refused(400, message) }
const busy = () => { throw new Refused(503, 'too many requests at once, try again in a few seconds') }

// A number JavaScript cannot hold (12345678901234567890) keeps its digits, so a payload comes out as it
// went in. Python's 60.0 is kept that way too, so number fields unwrap it.
const parse = (text: string) => {
  try {
    return JSON.parse(text, (_, v, c?: { source?: string }) =>
      typeof v === 'number' && c?.source !== undefined && String(v) !== c.source ? (JSON as any).rawJSON(c.source) : v)
  } catch { return bad('the body is not valid JSON, or nested too deep') }
}
function readJson(raw: Buffer) {
  let parts = 0
  for (const byte of raw) if (byte === 0x2c || byte === 0x5b || byte === 0x7b) parts++ // , [ {
  return parts <= MAX_PARTS ? parse(raw.toString()) : bad(`the body has more than ${MAX_PARTS} commas and brackets, send it in smaller parts`)
}
const num = (min: number, max: number, whole = true): Check => (v, f) => {
  if ((JSON as any).isRawJSON(v)) v = Number(v.rawJSON)
  return typeof v === 'number' && v >= min && v <= max && (!whole || Number.isInteger(v)) ? v : bad(`${f} must be a ${whole ? 'whole ' : ''}number from ${min} to ${max}`)
}
const orNull = (check: Check): Check => (v, f) => (v === null ? null : check(v, f))
const bool: Check = (v, f) => (typeof v === 'boolean' ? v : bad(`${f} must be true or false`))
const name: Check = (v, f) => (typeof v === 'string' && NAME.test(v) ? v : bad(`${f} must be 1 to 100 letters, digits or . _ : -`))
const label: Check = (v, f) => (typeof v === 'string' && v.length >= 1 && v.length <= 200 && !/[\p{Cc}\p{Cs}]/u.test(v) ? v : bad(`${f} must be a text of 1 to 200 characters without control characters`))
const text: Check = (v, f) => (typeof v === 'string' && v.length <= 200 ? v : bad(`${f} must be a text`))
const path: Check = (v) => { try { targetUrl('http://app', String(v)); return v } catch (e: any) { return bad(e.message) } }
const time: Check = (v, f) => {
  const t = typeof v === 'string' && /^\d{4}-\d\d-\d\dT[\d:.]+(Z|[+-]\d\d:\d\d)$/.test(v) ? Date.parse(v) : NaN
  // Date.parse turns 30 February into 2 March, so the day is checked on its own.
  if (!(t <= Date.now() + YEAR_S * 1000) || new Date(v.slice(0, 10)).toJSON()?.slice(0, 10) !== v.slice(0, 10)) bad(`${f} must be a time like 2027-01-31T08:00:00Z, at most a year ahead`)
  return new Date(Math.max(t, 0)).toISOString()
}
const payload: Check = (v, f) => {
  const s = JSON.stringify(v)
  return Buffer.byteLength(s) <= MAX_PAYLOAD ? s : bad(`${f} is larger than 256 KB`)
}

/** Refuses fields it does not know: a typing mistake in `per_key_concurency` must not pass in silence. */
function read(body: any, fields: Record<string, Check>, needed: string[] = []): Obj {
  if (typeof body !== 'object' || body === null || Array.isArray(body)) bad('a JSON object is needed')
  for (const f of needed) if (body[f] === undefined) bad(`${f} is missing`)
  return Object.fromEntries(Object.entries(body).map(([f, v]) => [f, Object.hasOwn(fields, f) ? fields[f](v, f) : bad(`unknown field ${f.slice(0, 50)}`)]))
}

const JOB = {
  queue: name, path, payload, key: orNull(label), idempotency_key: orNull(label), run_at: orNull(time), delay_s: orNull(num(0, YEAR_S, false)),
  priority: num(-1, 1), max_attempts: orNull(num(1, 100)), timeout_s: orNull(num(1, 3600)),
}
const readJob = (body: any): NewJob => {
  const j = read(body, JOB, ['queue', 'path'])
  if (j.run_at != null && j.delay_s != null) bad('give run_at or delay_s, not both')
  return { payload: 'null', ...j } as NewJob
}
const QUEUE = {
  concurrency: num(1, 1000), per_key_concurrency: orNull(num(1, 1000)), rate_limit: orNull(num(1, 10_000)), rate_period_s: num(1, 86_400),
  max_attempts: num(1, 100), timeout_s: num(1, 3600), paused: bool,
}
const SCHEDULE = { cron: text, timezone: text, queue: name, path, payload }

// --- Routes -----------------------------------------------------------------------------------------

const idOf = (s: string) => (/^\d{1,15}$/.test(s) ? Number(s) : bad('the job id must be a number'))
const decode = (s: string) => { try { return decodeURIComponent(s) } catch { return bad('the address has a broken % code') } }
const show = ({ payload, ...job }: Obj) => ({ ...job, payload: parse(payload) })

async function route(db: Db, app: number, method: string, url: URL, body: () => any, wake: () => void): Promise<[number, unknown]> {
  const [, v1, kind, id, action, ...rest] = url.pathname.split('/').map(decode)
  const at = `${method} ${kind}${id === undefined ? '' : '/:id'}${action === undefined ? '' : '/' + action}`
  if (v1 !== 'v1' || rest.length) throw new Refused(404, 'no such address')

  if (at === 'POST jobs') {
    const input = body()
    if (Array.isArray(input) && (input.length < 1 || input.length > MAX_BATCH)) bad(`send 1 to ${MAX_BATCH} jobs at a time`)
    const made = await jobs.enqueue(db, app, Array.isArray(input) ? input.map(readJob) : [readJob(input)])
    wake()
    return Array.isArray(input) ? [201, { jobs: made }] : [made[0].created ? 201 : 200, made[0]]
  }
  if (at === 'GET jobs') {
    const q = Object.fromEntries(url.searchParams)
    const f = read({ ...q, ...(q.before && { before: Number(q.before) }), limit: Number(q.limit ?? 50) },
      { queue: name, state: text, key: label, before: num(1, Number.MAX_SAFE_INTEGER), limit: num(1, 100) }, ['queue'])
    const list = await jobs.listJobs(db, app, f as any)
    return [200, { jobs: list, next_before: list.length === f.limit ? list.at(-1).id : null }]
  }
  if (at === 'POST jobs/:id' && id === 'cancel') {
    const { queue, key } = read(body(), { queue: name, key: label }, ['queue', 'key'])
    return [200, await jobs.cancelKey(db, app, queue, key)]
  }
  if (at === 'GET jobs/:id') return [200, show(await jobs.getJob(db, app, idOf(id)))]
  if (at === 'POST jobs/:id/cancel') return [200, await jobs.cancel(db, app, idOf(id))]
  if (at === 'POST jobs/:id/retry') {
    const job = await jobs.retry(db, app, idOf(id))
    wake()
    return [200, job]
  }
  if (at === 'PUT queues/:id') {
    // Only what is sent changes: an app that sends its limits at every start does not undo a pause.
    const set = Object.entries(read(body(), QUEUE))
    const queue = (await jobs.queueIds(db, app, [name(id, 'the queue name')])).get(id)
    const columns = set.map(([f], i) => `${f} = $${i + 2}`).join(', ') || 'name = name' // names from QUEUE, never from the request
    const [row] = await db.query(`UPDATE queues SET ${columns} WHERE id = $1
      RETURNING name, concurrency, per_key_concurrency, rate_limit, rate_period_s, max_attempts, timeout_s, paused`, [queue, ...set.map(([, v]) => v)])
    wake()
    return [200, row]
  }
  if (at === 'PUT schedules/:id') {
    const s = read(body(), SCHEDULE, ['cron', 'timezone', 'queue', 'path'])
    return [200, await putSchedule(db, app, name(id, 'the schedule name'), { payload: 'null', ...s } as any)]
  }
  if (at === 'GET schedules') return [200, { schedules: await db.query('SELECT name, cron, timezone, queue, path, next_at FROM schedules WHERE app_id = $1 ORDER BY name', [app]) }]
  if (at === 'DELETE schedules/:id') {
    const [row] = await db.query('DELETE FROM schedules WHERE app_id = $1 AND name = $2 RETURNING name', [app, name(id, 'the schedule name')])
    return row ? [200, row] : [404, { error: 'no such schedule' }]
  }
  if (at === 'GET stats') return [200, { queues: (await jobs.stats(db, app)).map(({ app: _, ...q }) => q) }]
  throw new Refused(404, 'no such address')
}

export async function handleApi(db: Db, wake: () => void, req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  const done: (() => void)[] = []
  let status = 500, answer: unknown = { error: 'something went wrong here, try again' }
  try {
    const key = /^Bearer (\S{1,200})$/.exec(req.headers.authorization ?? '')?.[1]
    // Looked up by its hash, so how long the lookup takes says nothing about a real key.
    const [app] = key ? await db.query('SELECT id FROM apps WHERE key_hash = $1', [hashKey(key)]) : []
    if (!app) throw new Refused(401, 'a valid API key is needed: Authorization: Bearer <key>')
    let held = 0
    done.push(() => count(-held))
    const count = (bytes: number) => { allBytes += bytes; appBytes.set(app.id, (appBytes.get(app.id) ?? 0) + bytes) }
    const raw = await readBody(req, req.method === 'POST' && url.pathname === '/v1/jobs' ? MAX_BODY : BIG_BODY, (bytes) => {
      if (allBytes + bytes > ALL_BYTES || (appBytes.get(app.id) ?? 0) + bytes > APP_BYTES) busy()
      count(bytes)
      held += bytes
    })
    if (raw.length > BIG_BODY) done.push(await bigBody(app.id) ?? busy())
    done.push(await request(app.id) ?? busy())
    ;[status, answer] = await route(db, app.id, req.method!, url, () => readJson(raw), wake)
  } catch (e: any) {
    if (e instanceof Refused) { status = e.status; answer = { error: e.message } }
    else {
      // Waited too long for a connection, a lock or an answer from the database.
      if (/timeout/i.test(e.message)) { status = 503; answer = { error: 'the database is too busy, try again in a few seconds' } }
      log(`${req.method} request failed: ${e.message}`)
    }
  } finally { for (const f of done) f() }
  if (status === 503) res.setHeader('retry-after', '5')
  if (!req.complete) res.setHeader('connection', 'close') // the rest of a body we do not want
  res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(answer))
}
