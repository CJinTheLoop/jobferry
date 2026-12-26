import assert from 'node:assert/strict'
import { createHmac } from 'node:crypto'
import { after, before, test } from 'node:test'
import { cleanup } from '../src/jobs.ts'
import type { Db } from '../src/db.ts'
import { addApp, app, call, cleanUp, count, freshDb, PASSWORD, service, sleep, until, type Service } from './helpers.ts'

let db: Db, url: string, s: Service, a: { id: number; key: string; secret: string }, b: typeof a, target: Awaited<ReturnType<typeof app>>, evil: typeof target
const api = (method: string, path: string, body?: unknown, key = a.key) => call(s, key, method, path, body)
const job = async (id: number) => (await api('GET', '/v1/jobs/' + id)).body
const later = { delay_s: 3600 }

before(async () => {
  evil = await app()
  target = await app(async (hit, res) => {
    if (hit.path === '/fail') { res.statusCode = 500; return res.end('it broke \0 <script>alert(1)</script>') }
    if (hit.path === '/redirect') { res.writeHead(302, { location: evil.url + '/stolen' }); return res.end() }
    if (hit.path === '/later') { if (hit.body.attempt > 3) return res.end(); res.statusCode = 429; return res.end('{"retry_after_s": 0.1}') }
    if (hit.path === '/slow') { await sleep(4500); return res.end() }
    if (hit.path === '/hang') return
    if (hit.path === '/half') { res.writeHead(200); return res.write('and then nothing') }
    if (hit.path === '/big') { res.statusCode = 500; return res.end('x'.repeat(5_000_000)) }
    res.end('{}')
  })
  ;({ db, url } = await freshDb())
  a = await addApp(db, 'a', target.url)
  b = await addApp(db, 'b', target.url)
  s = await service(url)
})
after(cleanUp)

test('a job is delivered once, signed, with the payload as it was sent', async () => {
  const payload = '{"big":12345678901234567890,"f":60.0,"e":1e999,"text":"å \\u0000 \\ud83d\\ude00","deep":[[{}]]}'
  const { status, body } = await api('POST', '/v1/jobs', `{"queue":"q","path":"/ok","key":"cust","timeout_s":60.0,"payload":${payload}}`)
  assert.equal(status, 201)
  await until(async () => (await job(body.id)).state === 'done')
  const hits = target.hits.filter((h) => h.body.id === body.id)
  assert.equal(hits.length, 1)
  const [{ raw, headers }] = hits
  assert.match(raw, /"big":12345678901234567890,"f":60\.0,"e":1e999/)
  assert.deepEqual([hits[0].body.queue, hits[0].body.key, hits[0].body.attempt], ['q', 'cust', 1])
  assert.equal(headers['x-queue-signature'], createHmac('sha256', a.secret).update(`${headers['x-queue-timestamp']}./ok.${raw}`).digest('hex'))
  assert.match((await api('GET', '/v1/jobs/' + body.id)).text, /12345678901234567890/)
})

test('large payloads arrive whole, more of them at once than are held in memory', async () => {
  const text = 'å'.repeat(100_000)
  const { status } = await api('POST', '/v1/jobs', [...Array(4)].map((_, n) => ({ queue: 'large', path: '/ok', payload: { n, text } })))
  assert.equal(status, 201)
  await Promise.all([...Array(4)].map((_, i) => api('POST', '/v1/jobs', [...Array(4)].map((_, n) => ({ queue: 'large', path: '/ok', payload: { n: 4 + i * 4 + n, text } })))))
  await until(async () => await count(db, `state = 'done' AND payload LIKE '%"text"%' AND octet_length(payload) > 100000`) === 20)
  const got = target.hits.filter((h) => h.body.queue === 'large')
  assert.deepEqual(got.map((h) => h.body.payload.n).sort((x, y) => x - y), [...Array(20).keys()])
  assert.ok(got.every((h) => h.body.payload.text === text))
})

test('a failing job is tried again, then dead, kept, and can be retried by hand', async () => {
  const { body } = await api('POST', '/v1/jobs', { queue: 'q', path: '/fail', max_attempts: 3 })
  await until(async () => (await job(body.id)).state === 'dead')
  const dead = await job(body.id)
  assert.deepEqual([dead.attempt, dead.failures], [3, 3])
  assert.match(dead.last_error, /^HTTP 500: it broke/)
  assert.equal((await api('POST', `/v1/jobs/${body.id}/retry`)).status, 200)
  await until(async () => (await job(body.id)).attempt === 6 && (await job(body.id)).state === 'dead')
  const ok = await api('POST', '/v1/jobs', { queue: 'q', path: '/ok' })
  await until(async () => (await job(ok.body.id)).state === 'done')
  assert.equal((await api('POST', `/v1/jobs/${ok.body.id}/retry`)).status, 409)
  assert.equal((await api('POST', `/v1/jobs/${ok.body.id}/cancel`)).status, 409)
})

test('retry_after waits and does not use up an attempt, up to a cap', async () => {
  const { body } = await api('POST', '/v1/jobs', { queue: 'q', path: '/later', max_attempts: 1 })
  await until(async () => (await job(body.id)).state === 'done')
  const done = await job(body.id)
  assert.deepEqual([done.attempt, done.failures, done.deferrals], [4, 0, 3])
  const at = target.hits.filter((h) => h.body.id === body.id).map((h) => h.at)
  assert.ok(at[1] - at[0] >= 950, 'waits at least the shortest time, 1 s')
  await db.query(`UPDATE jobs SET state = 'waiting', attempt = 0, deferrals = 50, finished_at = NULL WHERE id = $1`, [body.id])
  await until(async () => (await job(body.id)).state === 'dead')
})

test('a redirect is not followed', async () => {
  const { body } = await api('POST', '/v1/jobs', { queue: 'q', path: '/redirect', max_attempts: 1 })
  await until(async () => (await job(body.id)).state === 'dead')
  assert.match((await job(body.id)).last_error, /^HTTP 302/)
  assert.equal(evil.hits.length, 0)
})

test('a job that runs longer than its lease is renewed and delivered once', async () => {
  const { body } = await api('POST', '/v1/jobs', { queue: 'slow', path: '/slow' }) // 4.5 s, the lease is 3 s
  await until(async () => (await job(body.id)).state === 'done')
  assert.equal((await job(body.id)).attempt, 1)
})

test('timeouts, endless and huge answers', async () => {
  const send = async (path: string) => (await api('POST', '/v1/jobs', { queue: 'odd', path, max_attempts: 1, timeout_s: 1 })).body.id
  const [hang, half, big] = [await send('/hang'), await send('/half'), await send('/big')]
  await until(async () => (await job(hang)).state === 'dead')
  assert.match((await job(hang)).last_error, /timeout/)
  await until(async () => (await job(half)).state === 'done')
  await until(async () => (await job(big)).state === 'dead')
  assert.ok((await job(big)).last_error.length < 600)
})

test('a path that leaves the base URL is refused, and refused again at delivery', async () => {
  for (const path of ['//evil', '/../x', '/%2e%2e/x', '@evil', '/\\evil', '/a?b', 'http://evil', '', null, 5, {}])
    assert.equal((await api('POST', '/v1/jobs', { queue: 'q', path })).status, 400, String(path))
  const before = evil.hits.length
  const [{ id }] = await db.query(`INSERT INTO jobs (queue_id, path, payload, max_attempts) SELECT id, $1, 'null', 1 FROM queues WHERE name = 'q' AND app_id = $2 RETURNING id`,
    ['@' + new URL(evil.url).host + '/x', a.id])
  await until(async () => (await job(id)).state === 'dead')
  assert.equal(evil.hits.length, before)
})

test('an idempotency key makes one job per app and queue', async () => {
  const one = { queue: 'idem', path: '/ok', idempotency_key: 'k1', ...later }
  const first = await api('POST', '/v1/jobs', one)
  const again = await api('POST', '/v1/jobs', one)
  assert.deepEqual([first.status, again.status, again.body], [201, 200, { id: first.body.id, created: false }])
  assert.notEqual((await api('POST', '/v1/jobs', { ...one, queue: 'idem2' })).body.id, first.body.id)
  assert.equal((await api('POST', '/v1/jobs', one, b.key)).body.created, true)
  // The same key twice in one batch, next to an old one, and 20 requests at once.
  const batch = await api('POST', '/v1/jobs', [one, { ...one, idempotency_key: 'k2' }, { ...one, idempotency_key: 'k2' }, { queue: 'idem', path: '/ok', ...later }])
  assert.deepEqual(batch.body.jobs.map((j: any) => j.created), [false, true, false, true])
  assert.equal(batch.body.jobs[0].id, first.body.id)
  assert.equal(batch.body.jobs[1].id, batch.body.jobs[2].id)
  const race = await Promise.all(Array.from({ length: 20 }, () => api('POST', '/v1/jobs', { ...one, idempotency_key: 'race' })))
  assert.equal(new Set(race.map((r) => r.body.id)).size, 1)
  assert.equal(race.filter((r) => r.body.created).length, 1)
})

test('a batch is all or nothing', async () => {
  const n = await count(db, 'true')
  const r = await api('POST', '/v1/jobs', [{ queue: 'batch', path: '/ok' }, { queue: 'batch', path: '//evil' }])
  assert.equal(r.status, 400)
  assert.equal((await api('POST', '/v1/jobs', [])).status, 400)
  assert.equal((await api('POST', '/v1/jobs', Array(1001).fill({ queue: 'batch', path: '/ok' }))).status, 400)
  assert.equal(await count(db, 'true'), n)
})

test('refuses what it does not understand', async () => {
  const ok = { queue: 'v', path: '/ok' }
  for (const extra of [{ queu: 1 }, { queue: 'a b' }, { queue: 'x'.repeat(101) }, { key: '' }, { key: 'a\0' }, { key: 5 }, { priority: 2 }, { priority: 0.5 }, { delay_s: -1 }, { delay_s: '5' }, { timeout_s: 0 },
    { max_attempts: 0 }, { run_at: 'tomorrow' }, { run_at: '2026-01-01T00:00:00' }, { run_at: '2099-01-01T00:00:00Z' }, { run_at: '2026-02-30T00:00:00Z' }, { run_at: '2026-01-01T00:00:00Z', delay_s: 1 }, { payload: 'x'.repeat(256 * 1024) }])
    assert.equal((await api('POST', '/v1/jobs', { ...ok, ...extra })).status, 400, JSON.stringify(extra).slice(0, 60))
  for (const raw of ['', '{', 'null', '5', '"x"', '['.repeat(100_000) + ']'.repeat(100_000), `{"queue":"v","path":"/ok","payload":${'['.repeat(20_000)}${']'.repeat(20_000)}}`, '{"__proto__":{"queue":"v","path":"/ok"}}'])
    assert.equal((await api('POST', '/v1/jobs', raw)).status, 400, raw.slice(0, 40))
  assert.equal((await api('POST', '/v1/jobs', 'x'.repeat(1024 * 1024 + 1)).catch(() => ({ status: 413 }))).status, 413)
  for (const [m, p] of [['GET', '/v1/jobs'], ['GET', '/v1/jobs?queue=v&limit=0'], ['GET', '/v1/jobs?queue=v&state=odd'], ['GET', '/v1/jobs?queue=v&before=x'], ['GET', '/v1/jobs/abc'], ['PUT', '/v1/queues/a%20b'], ['PUT', '/v1/queues/%'], ['GET', '/v1/jobs/%zz']])
    assert.equal((await api(m, p, m === 'PUT' ? {} : undefined)).status, 400, p)
  for (const [m, p] of [['GET', '/v1/nothing'], ['DELETE', '/v1/jobs/1'], ['GET', '/v1/jobs/1/cancel/x'], ['GET', '/v1/jobs/999999999'], ['GET', '/v1/']]) assert.equal((await api(m, p)).status, 404, p)
  assert.equal(await count(db, `queue_id IN (SELECT id FROM queues WHERE name = 'v')`), 0)
  const chunked = await fetch(s.url + '/v1/jobs', { method: 'POST', headers: { authorization: 'Bearer ' + a.key }, body: new Blob(['{}']).stream(), duplex: 'half' } as RequestInit)
  assert.equal(chunked.status, 411)
})

test('a small text that parses into a lot of memory is refused, a full batch is not', async () => {
  for (const n of [100_000, 250_000, 349_000]) { // the last two ended the process
    const { status, body } = await api('POST', '/v1/jobs', '[' + '{},'.repeat(n) + '1]')
    assert.equal(status, 400)
    assert.match(body.error, /commas and brackets/)
  }
  const batch = JSON.stringify(Array(1000).fill({ queue: 'full', path: '/ok', payload: 'a'.repeat(950), ...later }))
  assert.ok(batch.length > 1_000_000 && batch.length < 1024 * 1024)
  assert.equal((await api('POST', '/v1/jobs', batch)).status, 201)
  assert.equal(s.proc.exitCode, null)
})

test('an app cannot see or change what belongs to another app', async () => {
  const mine = (await api('POST', '/v1/jobs', { queue: 'own', key: 'c', path: '/ok', payload: 'private', ...later })).body.id
  await api('PUT', '/v1/schedules/own', { cron: '0 0 1 1 *', timezone: 'UTC', queue: 'own', path: '/ok' })
  const other = (m: string, p: string, body?: unknown) => api(m, p, body, b.key)
  assert.equal((await other('GET', '/v1/jobs/' + mine)).status, 404)
  assert.equal((await other('POST', `/v1/jobs/${mine}/cancel`)).status, 404)
  assert.equal((await other('POST', `/v1/jobs/${mine}/retry`)).status, 404)
  assert.deepEqual((await other('GET', '/v1/jobs?queue=own')).body.jobs, [])
  assert.deepEqual((await other('POST', '/v1/jobs/cancel', { queue: 'own', key: 'c' })).body, { cancelled: 0, running: 0 })
  assert.deepEqual((await other('GET', '/v1/schedules')).body.schedules, [])
  assert.equal((await other('DELETE', '/v1/schedules/own')).status, 404)
  await other('PUT', '/v1/queues/own', { paused: true, concurrency: 1 })
  await other('PUT', '/v1/schedules/own', { cron: '5 5 5 5 *', timezone: 'UTC', queue: 'own', path: '/other' })
  assert.deepEqual(await db.query(`SELECT paused, concurrency FROM queues WHERE name = 'own' AND app_id = $1`, [a.id]), [{ paused: false, concurrency: 10 }])
  assert.equal((await api('GET', '/v1/schedules')).body.schedules.find((x: any) => x.name === 'own').path, '/ok')
  assert.ok(!(await other('GET', '/v1/stats')).text.includes('"idem2"'))
  assert.equal((await job(mine)).state, 'waiting')
  for (const key of ['', 'sq_wrong', a.key + 'x', a.secret]) assert.equal((await api('GET', '/v1/stats', undefined, key || ' ')).status, 401)
  assert.equal((await fetch(s.url + '/v1/stats')).status, 401)
})

test('cancel: one job, or all of one customer', async () => {
  const make = (key: string) => api('POST', '/v1/jobs', Array(3).fill({ queue: 'cancel', key, path: '/ok', ...later }))
  const [x, y] = [(await make('x')).body.jobs, (await make('y')).body.jobs]
  assert.equal((await api('POST', `/v1/jobs/${x[0].id}/cancel`)).body.state, 'cancelled')
  assert.deepEqual((await api('POST', '/v1/jobs/cancel', { queue: 'cancel', key: 'x' })).body, { cancelled: 2, running: 0 })
  assert.equal((await job(y[0].id)).state, 'waiting')
  // A running job that is cancelled is not tried again.
  const running = (await api('POST', '/v1/jobs', { queue: 'cancel', key: 'z', path: '/hang', timeout_s: 1 })).body.id
  await until(async () => (await job(running)).state === 'running')
  assert.deepEqual((await api('POST', '/v1/jobs/cancel', { queue: 'cancel', key: 'z' })).body, { cancelled: 0, running: 1 })
  await until(async () => (await job(running)).state === 'cancelled')
  assert.equal((await job(running)).attempt, 1)
})

test('list: pages, states and customers', async () => {
  await api('POST', '/v1/jobs', Array.from({ length: 7 }, (_, i) => ({ queue: 'list', key: i % 2 ? 'odd' : 'even', path: '/ok', ...later })))
  const seen: number[] = []
  for (let next: any = '', i = 0; next !== null && i < 9; i++) {
    const { body } = await api('GET', `/v1/jobs?queue=list&limit=3${next && '&before=' + next}`)
    seen.push(...body.jobs.map((j: any) => j.id)); next = body.next_before
  }
  assert.equal(seen.length, 7)
  assert.deepEqual(seen, [...seen].sort((p, q) => q - p))
  assert.equal((await api('GET', '/v1/jobs?queue=list&key=odd&state=waiting')).body.jobs.length, 3)
  assert.equal((await api('GET', '/v1/jobs?queue=list&state=done')).body.jobs.length, 0)
})

test('queue settings: only what is sent changes', async () => {
  await api('PUT', '/v1/queues/set', { concurrency: 3, rate_limit: 5, paused: true })
  const { body } = await api('PUT', '/v1/queues/set', { concurrency: 4 })
  assert.deepEqual([body.concurrency, body.rate_limit, body.paused], [4, 5, true])
  assert.equal((await api('PUT', '/v1/queues/set', { rate_limit: null })).body.rate_limit, null)
  assert.equal((await api('PUT', '/v1/queues/set', { concurency: 4 })).status, 400)
  const { id } = (await api('POST', '/v1/jobs', { queue: 'set', path: '/ok' })).body
  await sleep(1200)
  assert.equal((await job(id)).state, 'waiting', 'paused')
  await api('PUT', '/v1/queues/set', { paused: false })
  await until(async () => (await job(id)).state === 'done')
})

test('a missed schedule runs once, also when the app sends it again at start', async () => {
  const daily = { cron: '0 3 * * *', timezone: 'Europe/Berlin', queue: 'cron', path: '/tick', payload: { n: 1 } }
  await api('PUT', '/v1/schedules/daily', daily)
  const [{ next_at }] = await db.query(`SELECT next_at FROM schedules WHERE name = 'daily'`)
  assert.ok(next_at > new Date())
  // As after three days of the service being down, with the app starting before the service looks.
  s.proc.kill('SIGKILL'); await s.exited
  await db.query(`UPDATE schedules SET next_at = now() - interval '3 days' WHERE name = 'daily'`)
  const { putSchedule } = await import('../src/schedules.ts')
  await putSchedule(db, a.id, 'daily', { ...daily, payload: '{"n":1}' })
  s = await service(url)
  const second = await service(url) // two copies, one run
  await until(() => target.hits.some((h) => h.path === '/tick'))
  await sleep(2500)
  assert.equal(target.hits.filter((h) => h.path === '/tick').length, 1)
  assert.equal((await db.query(`SELECT next_at FROM schedules WHERE name = 'daily'`))[0].next_at > new Date(), true)

  // 200 schedules per app: one more is refused, a known one can still be changed.
  await db.query(`INSERT INTO schedules SELECT app_id, 'more-' || n, cron, timezone, queue, path, payload, next_at FROM schedules, generate_series(1, 199) n WHERE name = 'daily'`)
  assert.equal((await api('PUT', '/v1/schedules/extra', daily)).status, 400)
  assert.equal((await api('PUT', '/v1/schedules/daily', { ...daily, cron: '0 4 * * *' })).status, 200)
  await db.query(`DELETE FROM schedules WHERE name LIKE 'more-%'`)
  second.proc.kill('SIGTERM'); assert.equal(await second.exited, 0)
  for (const bad of [{ cron: '61 * * * *' }, { timezone: 'No/Where' }, { path: '//x' }, { cron: '0 0 30 2 *' }]) assert.equal((await api('PUT', '/v1/schedules/bad', { ...daily, ...bad })).status, 400)
  assert.equal((await api('DELETE', '/v1/schedules/daily')).status, 200)
  assert.equal((await api('PUT', '/v1/schedules/daily%3Ax', daily)).body.name, 'daily:x') // how a client sends the name daily:x
  assert.equal((await api('DELETE', '/v1/schedules/daily%3Ax')).status, 200)
})

test('old finished jobs are deleted, dead ones later', async () => {
  const { jobs } = (await api('POST', '/v1/jobs', Array(5).fill({ queue: 'old', path: '/ok', ...later }))).body
  const set = (i: number, state: string, days: number) => db.query(`UPDATE jobs SET state = $2, finished_at = now() - make_interval(days => $3) WHERE id = $1`, [jobs[i].id, state, days])
  await set(0, 'done', 8); await set(1, 'done', 6); await set(2, 'dead', 8); await set(3, 'dead', 31)
  await cleanup(db, 1)
  assert.deepEqual((await api('GET', '/v1/jobs?queue=old')).body.jobs.map((j: any) => j.id), [4, 2, 1].map((i) => jobs[i].id))
})

test('health and stats', async () => {
  assert.equal((await fetch(s.url + '/health')).status, 200)
  const { queues } = (await api('GET', '/v1/stats')).body
  const q = queues.find((x: any) => x.queue === 'q')
  assert.ok(q.done_last_hour >= 2 && q.dead_last_hour >= 1, JSON.stringify(q))
  assert.equal(queues.some((x: any) => x.app !== undefined && x.app !== 'a'), false)
})

test('status page: password, no script from an error, retry only with its token', async () => {
  const login = (p: string) => ({ authorization: 'Basic ' + Buffer.from('any:' + p).toString('base64') })
  assert.equal((await fetch(s.url + '/')).status, 401)
  assert.equal((await fetch(s.url + '/', { headers: login('wrong') })).status, 401)
  assert.equal((await fetch(s.url + '/retry', { method: 'POST', body: 'id=1' })).status, 401)
  const res = await fetch(s.url + '/', { headers: login(PASSWORD) })
  const html = await res.text()
  assert.equal(res.status, 200)
  assert.ok(html.includes('&#60;script&#62;') && !html.includes('<script'))
  assert.match(res.headers.get('content-security-policy')!, /default-src 'none'/)
  const [{ id }] = await db.query(`SELECT id FROM jobs WHERE state = 'dead' AND path = '/fail' LIMIT 1`)
  const retry = (body: string) => fetch(s.url + '/retry', { method: 'POST', headers: login(PASSWORD), body: new URLSearchParams(body), redirect: 'manual' })
  assert.equal((await retry(`id=${id}`)).status, 403)
  assert.equal((await retry(`id=${id}&csrf=${'0'.repeat(64)}`)).status, 403)
  const before = (await job(id)).attempt
  assert.equal((await retry(`id=${id}&csrf=${/name="csrf" value="(\w+)"/.exec(html)![1]}`)).status, 303)
  await until(async () => (await job(id)).attempt > before)
})

test('does not start without a long status password, and logs no secrets', async () => {
  const bad = await service(url, { STATUS_PASSWORD: 'short' })
  assert.equal(await bad.exited, 1)
  for (const secret of [a.key, a.secret, PASSWORD, '12345678901234567890', 'it broke', 'private']) assert.ok(!s.log().includes(secret))
})
