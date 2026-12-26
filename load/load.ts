// The load test behind docs/load-test.md: npm run load
// The service copies and Postgres share two CPU cores (CORES). This process plays the
// app and the callers, outside those cores. Every part checks its promise and stops the run if it fails.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import type { Db } from '../src/db.ts'
import { addApp, app, busiest, call, cleanUp, count, freshDb, service, sleep, until, type Service } from '../test/helpers.ts'

const CORES = process.env.CORES ?? '0,1'
const pin = (pid: number | string) => execFileSync('taskset', ['-acp', CORES, String(pid)], { stdio: 'ignore' })
const mb = (kb: number) => Math.round(kb / 1024)
const field = (file: string, name: string) => { try { return Number(new RegExp(`^${name}:\\s+(\\d+)`, 'm').exec(readFileSync(file, 'utf8'))?.[1] ?? 0) } catch { return 0 } }
const show = (what: string, value: unknown) => console.log(what.padEnd(58), value)
const part = (name: string) => console.log('\n## ' + name)
const pct = (list: number[], p: number) => [...list].sort((a, b) => a - b)[Math.min(list.length - 1, Math.floor(list.length * p))]
const seconds = (from: number) => (performance.now() - from) / 1000

const pg = process.env.PG_PID
if (!pg) throw new Error('run with npm run load')
pin(pg)
// Real memory of Postgres: shared pages counted once (Pss), over all its processes.
let pgPeak = 0
const pgMemory = () => {
  const children = readFileSync(`/proc/${pg}/task/${pg}/children`, 'utf8').trim().split(' ')
  return [pg, ...children].reduce((sum, pid) => sum + field(`/proc/${pid}/smaps_rollup`, 'Pss'), 0)
}
setInterval(() => { pgPeak = Math.max(pgPeak, pgMemory()) }, 1000).unref()
const peak = (s: Service) => mb(field(`/proc/${s.proc.pid}/status`, 'VmHWM'))
// As in production, where LEASE_S is 30; 10 here so a killed copy's jobs come back within the test.
// COPY_ENV: extra environment of the copies as JSON, to try out settings.
const copy = async (url: string) => { const s = await service(url, { LEASE_S: '10', BACKOFF_S: '1', ...JSON.parse(process.env.COPY_ENV || '{}') }); pin(s.proc.pid!); return s }

async function enqueue(s: Service, key: string, jobs: object[]) {
  const batches = Array.from({ length: Math.ceil(jobs.length / 1000) }, (_, i) => jobs.slice(i * 1000, i * 1000 + 1000))
  await Promise.all(Array.from({ length: 4 }, async () => {
    for (let b; (b = batches.shift());) { const r = await call(s, key, 'POST', '/v1/jobs', b); assert.ok(r.status < 300, r.text) }
  }))
}
const spread = (n: number, customers: number, queue: string, path = '/w') => Array.from({ length: n }, (_, i) => ({ queue, path, key: 'small' + (i % customers), payload: { n: i } }))
const same = (n: number, queue: string, path = '/w') => Array.from({ length: n }, (_, i) => ({ queue, path, key: 'greedy', payload: { n: i } }))

async function hundredThousand() {
  part('100,000 jobs, two copies, kill -9 twice')
  const { db, url } = await freshDb()
  const total = Number(process.env.JOBS ?? 100_000)
  const seen = new Map<number, number>(), leases = new Set<string>()
  const live = new Map<number, number>()
  let now = 0, top = 0, twice = 0, overlap = 0
  const target = await app(async (hit, res) => {
    const { id, attempt } = hit.body
    target.hits.length = 0 // keep no list of 100,000
    if (leases.has(`${id}:${attempt}`)) twice++
    leases.add(`${id}:${attempt}`)
    seen.set(id, (seen.get(id) ?? 0) + 1)
    if (live.get(id)) overlap++
    live.set(id, (live.get(id) ?? 0) + 1)
    top = Math.max(top, ++now)
    res.on('close', () => { now--; live.set(id, live.get(id)! - 1) })
    await sleep(5)
    res.end('{}')
  })
  const a = await addApp(db, 'load', target.url)
  const copies = [await copy(url), await copy(url)]
  await call(copies[0], a.key, 'PUT', '/v1/queues/main', { concurrency: 100, paused: true })
  let t = performance.now()
  await enqueue(copies[0], a.key, [...same(total / 2, 'main'), ...spread(total / 2, 50, 'main')])
  show('enqueued per second (batches of 1,000, 4 callers)', Math.round(total / seconds(t)))
  await call(copies[0], a.key, 'PUT', '/v1/queues/main', { paused: false })
  t = performance.now()
  const peaks: number[] = []
  for (const share of [0.3, 0.6]) {
    await until(() => seen.size >= total * share, 600_000)
    const { i } = await busiest(copies)
    peaks.push(peak(copies[i]))
    copies[i].proc.kill('SIGKILL')
    await copies[i].exited
    copies[i] = await copy(url)
  }
  await until(async () => (await sleep(200), seen.size >= total * 0.99), 600_000)
  show('finished per second, kills included', Math.round(seen.size / seconds(t)))
  await until(async () => (await sleep(200), await count(db, `state = 'done'`) === total), 60_000)
  peaks.push(...copies.map(peak))
  show('jobs done / lost', `${await count(db, `state = 'done'`)} / ${total - seen.size}`)
  show('jobs delivered more than once (their copy was killed)', [...seen.values()].filter((n) => n > 1).length)
  show('one lease delivered twice / one job twice at once', `${twice} / ${overlap}`)
  show('most at once (limit 100)', top)
  show('peak memory of the four processes, MB', peaks.join(', '))
  assert.equal(seen.size, total); assert.equal(twice, 0); assert.equal(overlap, 0); assert.ok(top <= 100)
  assert.ok(await count(db, 'deferrals > 0') > 0, 'the kills hit running jobs')
  copies.forEach((c) => c.proc.kill('SIGKILL'))
}

async function fairness() {
  part('1 customer with 20,000 jobs, then 50 with 20 each')
  const { db, url } = await freshDb()
  let greedy = 0, small = 0, greedyBefore = 0
  const target = await app(async (hit, res) => {
    if (hit.body.key === 'greedy') greedy++
    else if (++small === 1000) greedyBefore = greedy
    await sleep(50); res.end('{}')
  })
  const a = await addApp(db, 'load', target.url)
  const copies = [await copy(url), await copy(url)]
  await call(copies[0], a.key, 'PUT', '/v1/queues/main', { concurrency: 20 })
  await enqueue(copies[0], a.key, same(20_000, 'main'))
  await sleep(2000)
  const before = greedy, t = performance.now()
  await enqueue(copies[1], a.key, spread(1000, 50, 'main'))
  await until(() => small === 1000, 120_000)
  show('seconds until all 1,000 small jobs had started', seconds(t).toFixed(1))
  show('jobs of the big customer started in that time', greedyBefore - before)
  show('seconds they would wait first in, first out', Math.round((20_000 - before) * 0.05 / 20))
  assert.ok(greedyBefore - before < 500)
  await sleep(1100) // the counters are written once a second
  const [{ n }] = await db.query(`SELECT sum(idx_tup_read)::int AS n FROM pg_stat_user_indexes WHERE relname = 'jobs'`)
  show('index entries read for each job started', Math.round(n / (greedy + small)))
  assert.ok(n / (greedy + small) < 200, 'a claim reads the backlog')
  copies.forEach((c) => c.proc.kill('SIGKILL'))
}

async function rate() {
  part('Rate limit 50 per 5 s, two copies, 400 jobs')
  const { db, url } = await freshDb()
  const at: number[] = []
  const target = await app((_, res) => { at.push(performance.now()); res.end('{}') })
  const a = await addApp(db, 'load', target.url)
  const copies = [await copy(url), await copy(url)]
  await call(copies[0], a.key, 'PUT', '/v1/queues/main', { concurrency: 50, rate_limit: 50, rate_period_s: 5 })
  const t = performance.now()
  await enqueue(copies[0], a.key, spread(400, 10, 'main'))
  await until(() => at.length === 400, 120_000)
  const window = (ms: number) => Math.max(...at.map((from) => at.filter((x) => x >= from && x < from + ms).length))
  show('seconds (the limit allows no less than 35)', seconds(t).toFixed(1))
  show('most in any 5 s, as the app saw it', window(5000))
  show('most in any 4.9 s', window(4900))
  assert.ok(window(4900) <= 50)
  copies.forEach((c) => c.proc.kill('SIGKILL'))
}

async function fill(db: Db, queue: number, from: number, to: number, key: string) {
  for (let i = from; i < to; i += 50_000) // under the statement timeout
    await db.query(`INSERT INTO jobs (queue_id, key, path, payload) SELECT $1, ${key}, '/w', '{"n":' || i || '}' FROM generate_series($2::int, $3::int) i`, [queue, i + 1, Math.min(i + 50_000, to)])
}

async function backlog(what: string, key: string) {
  part(what)
  const { db, url } = await freshDb()
  const target = await app((_, res) => { target.hits.length = 0; res.end('{}') })
  const a = await addApp(db, 'load', target.url)
  const [{ id: queue }] = await db.query(`INSERT INTO queues (app_id, name, concurrency) VALUES ($1, 'main', 1000000) RETURNING id`, [a.id])
  let have = 0
  for (const size of [1000, 100_000, 500_000]) {
    await fill(db, queue, have, size, key)
    have = size
    await db.query('ANALYZE jobs'); await db.query('ANALYZE lanes')
    for (const n of [1, 50]) {
      const times: number[] = []
      let pages = 0
      for (let i = 0; i < 100; i++) {
        const [plan] = await db.query(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM claim_jobs('w', ${n}, 1000000, '{}', 30)`)
        const p = plan['QUERY PLAN'][0]
        times.push(p['Execution Time'])
        pages += p.Plan['Shared Hit Blocks'] + p.Plan['Shared Read Blocks']
        // Back as they were, so the backlog keeps its size and no claim meets a pile of running jobs.
        await db.query(`UPDATE jobs SET state = 'waiting' WHERE state = 'running' AND queue_id = $1`, [queue])
      }
      show(`claim ${n} of ${size}: ms median / 95% / worst, pages`, `${pct(times, 0.5).toFixed(2)} / ${pct(times, 0.95).toFixed(2)} / ${pct(times, 1).toFixed(2)}, ${Math.round(pages / 100)}`)
    }
  }
  await db.query('UPDATE queues SET concurrency = 100')
  let done = 0
  const copies = [await copy(url), await copy(url)]
  await until(async () => (done = await count(db, `state = 'done'`)) > 1000, 60_000)
  const t = performance.now()
  await sleep(10_000)
  show('finished per second with 500,000 waiting, two copies', Math.round((await count(db, `state = 'done'`) - done) / seconds(t)))
  const s = performance.now()
  await call(copies[0], a.key, 'GET', '/v1/stats')
  show('ms for GET /v1/stats', Math.round(performance.now() - s))
  copies.forEach((c) => c.proc.kill('SIGKILL'))
}

async function bigPayloads() {
  part('2,001 jobs with a payload of 250 KB (two bytes a letter in memory), 20 callers at once, one copy')
  const { db, url } = await freshDb()
  let got = 0
  const target = await app(async (_, res) => { target.hits.length = 0; got++; await sleep(200); res.end('{}') })
  const a = await addApp(db, 'load', target.url)
  const one = await copy(url)
  await call(one, a.key, 'PUT', '/v1/queues/main', { concurrency: 100 })
  const payload = 'x'.repeat(250_000) + '\u{1F600}'
  let left = 2001 / 3, busy = 0
  await Promise.all(Array.from({ length: 20 }, async () => {
    while (left-- > 0) {
      const send = () => call(one, a.key, 'POST', '/v1/jobs', Array.from({ length: 3 }, () => ({ queue: 'main', path: '/w', payload })))
      let r = await send()
      for (; r.status === 503; r = await send()) { busy++; await sleep(500) } // the line for big bodies is full: come back
      assert.ok(r.status < 300, r.text)
    }
  })).catch(async (e) => { await sleep(1000); throw new Error(`exit ${one.proc.exitCode} ${one.proc.signalCode}: ${one.log().slice(0, 1500)}`, { cause: e }) })
  await until(() => got >= 2001 || one.proc.exitCode !== null, 60_000, async () => ({ got, jobs: await db.query('SELECT state, count(*) FROM jobs GROUP BY state') }))
  assert.equal(one.proc.exitCode, null, one.log().slice(-1500))
  show('peak memory of the process, MB', peak(one))
  show('told to come back (503)', busy)
  one.proc.kill('SIGKILL')
}

const parts: Record<string, () => Promise<void>> = {
  jobs: hundredThousand, fair: fairness, rate, big: bigPayloads,
  backlog: () => backlog('500,000 waiting, 51 customers (half of it one customer)', `CASE WHEN i % 2 = 0 THEN 'greedy' ELSE 'small' || i % 100 END`),
  customers: () => backlog('500,000 waiting, 100,000 customers', `'c' || i % 100000`),
}
try {
  for (const [name, run] of Object.entries(parts)) {
    if (process.argv.length > 2 && !process.argv.includes(name)) continue
    pgPeak = 0
    await run()
    show('peak memory of Postgres, MB', mb(pgPeak))
    await cleanUp()
  }
} finally { await cleanUp() }
