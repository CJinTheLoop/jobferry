// The promises that matter most, with real processes that are killed.
import assert from 'node:assert/strict'
import { after, test } from 'node:test'
import type { Db } from '../src/db.ts'
import { addApp, app, busiest, call, cleanUp, count, freshDb, service, sleep, until, type Hit } from './helpers.ts'

after(cleanUp)

/** Every waiting job must have a lane, or it would never run; and a lane is never later than its first job. */
async function checkLanes(db: Db) {
  // Not now(): that is from before the query's snapshot, so a lane set to now() in between looked too late.
  const [{ n }] = await db.query(`SELECT count(*) AS n FROM (SELECT queue_id, key, min(run_at) AS first FROM jobs WHERE state = 'waiting' GROUP BY 1, 2) w
    LEFT JOIN lanes l USING (queue_id, key) WHERE l.key IS NULL OR l.turn_at > greatest(w.first, clock_timestamp())`)
  assert.equal(n, 0, 'waiting jobs without a place in line')
}
/** The most handlers at work at one moment, from start and end times seen by the app. */
const most = (spans: { from: number; to: number }[]) => Math.max(0, ...spans.map((s) => spans.filter((o) => o.from <= s.from && s.from < o.to).length))

test('kill -9 of one of two copies: nothing lost, no lease held twice, limits held', { timeout: 120_000 }, async () => {
  const { db, url } = await freshDb()
  const spans: { id: number; key: string; attempt: number; from: number; to: number }[] = []
  const target = await app(async (hit, res) => {
    const span = { id: hit.body.id, key: hit.body.key, attempt: hit.body.attempt, from: performance.now(), to: Infinity }
    spans.push(span)
    res.on('close', () => { span.to = performance.now() }) // also when the service was killed
    await sleep(10 + Math.random() * 30)
    res.statusCode = Math.random() < 0.05 ? 500 : 200
    res.end()
  })
  const a = await addApp(db, 'a', target.url)
  const copies = [await service(url), await service(url)]
  await call(copies[0], a.key, 'PUT', '/v1/queues/q', { concurrency: 20, per_key_concurrency: 3, max_attempts: 50 })
  const total = 3000
  for (let i = 0; i < total; i += 500)
    await call(copies[1], a.key, 'POST', '/v1/jobs', Array.from({ length: 500 }, (_, n) => ({ queue: 'q', key: 'c' + (n % 25), path: '/w' })))
  for (let kills = 0; kills < 4; kills++) {
    await sleep(700)
    // The leases of a killed copy count towards the limit until they run out, so at first nothing may be running.
    let i = 0
    await until(async () => { const b = await busiest(copies); i = b.i; return b.running > 0 })
    copies[i].proc.kill('SIGKILL')
    await copies[i].exited
    copies[i] = await service(url)
  }
  await until(async () => await count(db, `state = 'done'`) === total, 60_000, () => db.query('SELECT state, count(*) FROM jobs GROUP BY 1'))
  assert.equal(new Set(spans.map((s) => s.id)).size, total)
  assert.equal(new Set(spans.map((s) => `${s.id}:${s.attempt}`)).size, spans.length, 'one lease was delivered twice')
  const byJob = Map.groupBy(spans, (s) => s.id)
  for (const [id, runs] of byJob) assert.ok(most(runs) <= 1, `job ${id} ran twice at the same time`)
  assert.ok(most(spans) <= 20, `${most(spans)} at once, the limit is 20`)
  for (const [key, runs] of Map.groupBy(spans, (s) => s.key)) assert.ok(most(runs) <= 3, `${most(runs)} at once for ${key}, the limit is 3`)
  assert.ok(await count(db, 'deferrals > 0') >= 20, 'the kills hit running jobs')
  assert.equal((await db.query('SELECT count(*) AS n FROM lanes'))[0].n, 0)
})

test('a copy that was frozen does not overwrite the result of the one that took over', { timeout: 60_000 }, async () => {
  const { db, url } = await freshDb()
  const answers: (() => void)[] = []
  const target = await app((hit, res) => { answers.push(() => { res.statusCode = hit.body.attempt === 1 ? 500 : 200; res.end() }) })
  const a = await addApp(db, 'a', target.url)
  const one = await service(url)
  const { id } = (await call(one, a.key, 'POST', '/v1/jobs', { queue: 'q', path: '/w', max_attempts: 1 })).body
  await until(() => answers.length === 1)
  one.proc.kill('SIGSTOP')
  await service(url)
  await until(() => answers.length === 2) // the lease ran out and the second copy started it
  answers[1]()
  await until(async () => await count(db, `state = 'done'`) === 1)
  answers[0]() // the frozen one now hears "failed, no attempts left"
  one.proc.kill('SIGCONT')
  await sleep(1500)
  assert.deepEqual(await db.query('SELECT state, attempt, failures FROM jobs WHERE id = $1', [id]), [{ state: 'done', attempt: 2, failures: 0 }])
})

test('SIGTERM: running jobs finish, slow ones go back without using an attempt', { timeout: 60_000 }, async () => {
  const { db, url } = await freshDb()
  const target = await app(async (hit, res) => { if (hit.path === '/fast') { await sleep(800); res.end() } })
  const a = await addApp(db, 'a', target.url)
  const one = await service(url, { SHUTDOWN_GRACE_S: '2' })
  await call(one, a.key, 'POST', '/v1/jobs', [{ queue: 'q', path: '/fast' }, { queue: 'q', path: '/stuck', max_attempts: 1 }])
  await until(() => target.hits.length === 2)
  await call(one, a.key, 'PUT', '/v1/queues/q', { paused: true })
  one.proc.kill('SIGTERM')
  assert.equal(await one.exited, 0)
  assert.deepEqual(await db.query('SELECT path, state, attempt, failures, deferrals FROM jobs ORDER BY id'), [
    { path: '/fast', state: 'done', attempt: 1, failures: 0, deferrals: 0 }, { path: '/stuck', state: 'waiting', attempt: 1, failures: 0, deferrals: 1 }])
  await checkLanes(db)
})

test('the rate limit is shared by two copies and never passed in any window', { timeout: 60_000 }, async () => {
  const { db, url } = await freshDb()
  const target = await app()
  const a = await addApp(db, 'a', target.url)
  const [one] = await Promise.all([service(url), service(url)])
  await call(one, a.key, 'PUT', '/v1/queues/ai', { rate_limit: 5, rate_period_s: 2, concurrency: 50 })
  await call(one, a.key, 'POST', '/v1/jobs', Array.from({ length: 30 }, (_, i) => ({ queue: 'ai', key: 'c' + (i % 7), path: '/w' })))
  await until(async () => await count(db, `state = 'done'`) === 30, 30_000)
  const started = (await db.query('SELECT started_at FROM jobs ORDER BY 1')).map((r) => +r.started_at)
  for (let i = 5; i < 30; i++) assert.ok(started[i] - started[i - 5] >= 1990, `6 jobs within ${started[i] - started[i - 5]} ms`)
  assert.ok(started[29] - started[0] < 13_000, 'and it is not much slower than it may be')
})

test('fair: a customer with 1 job does not wait for one with 5,000, and priority works within a customer', { timeout: 60_000 }, async () => {
  const { db, url } = await freshDb()
  const order: Hit[] = []
  const target = await app(async (hit, res) => { order.push(hit); await sleep(5); res.end() })
  const a = await addApp(db, 'a', target.url)
  const s = await service(url)
  await call(s, a.key, 'PUT', '/v1/queues/q', { concurrency: 4, paused: true })
  // One at a time: two jobs sent at the same moment can arrive in either order.
  await call(s, a.key, 'PUT', '/v1/queues/one', { concurrency: 1, paused: true })
  for (let i = 0; i < 5; i++) await call(s, a.key, 'POST', '/v1/jobs', Array(1000).fill({ queue: 'q', key: 'greedy', path: '/w', priority: 1 }))
  await call(s, a.key, 'POST', '/v1/jobs', Array.from({ length: 20 }, (_, i) => ({ queue: 'q', key: 'small' + i, path: '/w' })))
  await call(s, a.key, 'POST', '/v1/jobs', [-1, 0, 1].map((priority) => ({ queue: 'one', key: 'prio', path: '/w', priority, payload: priority })))
  for (const queue of ['q', 'one']) await call(s, a.key, 'PUT', '/v1/queues/' + queue, { paused: false })
  await until(() => order.filter((h) => h.body.key !== 'greedy').length === 23, 20_000)
  const last = order.findLastIndex((h) => h.body.key.startsWith('small'))
  assert.ok(last < 60, `the last small customer was number ${last}`)
  assert.deepEqual(order.filter((h) => h.body.key === 'prio').map((h) => h.body.payload), [1, 0, -1])
  await checkLanes(db)
})

test('many callers at once: no error, no job without a place in line', { timeout: 60_000 }, async () => {
  const { db, url } = await freshDb()
  const target = await app((_, res) => { res.statusCode = Math.random() < 0.3 ? 500 : 200; res.end() })
  const a = await addApp(db, 'a', target.url)
  const [one, two] = await Promise.all([service(url), service(url)])
  const keys = Array.from({ length: 12 }, (_, i) => 'k' + i)
  await Promise.all(Array.from({ length: 12 }, async (_, w) => {
    for (let i = 0; i < 12; i++) {
      const batch = Array.from({ length: 40 }, () => ({ queue: 'q' + (Math.random() * 3 | 0), key: keys[Math.random() * 12 | 0], path: '/w', max_attempts: 3, delay_s: Math.random() < 0.3 ? 1 : 0 }))
      assert.equal((await call(w % 2 ? one : two, a.key, 'POST', '/v1/jobs', batch)).status, 201)
      if (i % 4 === 0) assert.equal((await call(one, a.key, 'POST', '/v1/jobs/cancel', { queue: 'q0', key: keys[w] })).status, 200)
    }
  }))
  await until(async () => await count(db, `state IN ('waiting', 'running')`) === 0, 40_000, () => db.query('SELECT state, count(*) FROM jobs GROUP BY 1'))
  assert.equal(await count(db, 'true'), 12 * 12 * 40)
  for (const s of [one, two]) assert.ok(!/failed|could not/.test(s.log()), s.log())
})
