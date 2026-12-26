// One app that is slow, or stuck, must not hold up another app.
import assert from 'node:assert/strict'
import net, { type AddressInfo } from 'node:net'
import { after, test } from 'node:test'
import pg from 'pg'
import { addApp, app, call, cleanUp, count, freshDb, service, sleep, until } from './helpers.ts'

after(cleanUp)
const big = 'x'.repeat(100_000)

test('an app with several queues full of slow jobs leaves room for another app', async () => {
  const { db, url } = await freshDb()
  const slow = await app(async (_, res) => { await sleep(20_000); res.end() }), quick = await app()
  const a = await addApp(db, 'a', slow.url), b = await addApp(db, 'b', quick.url)
  const s = await service(url, { SLOTS: '10' })
  for (const queue of ['q1', 'q2', 'q3', 'q4']) {
    await call(s, a.key, 'PUT', '/v1/queues/' + queue, { concurrency: 10 })
    await call(s, a.key, 'POST', '/v1/jobs', Array.from({ length: 10 }, () => ({ queue, path: '/w' })))
  }
  await until(() => slow.hits.length >= 5)
  await sleep(1200) // two more polls
  assert.equal(slow.hits.length, 5, 'half the slots')
  const at = Date.now()
  await call(s, b.key, 'POST', '/v1/jobs', { queue: 'q1', path: '/w' })
  await until(() => quick.hits.length === 1, 3000)
  assert.ok(Date.now() - at < 3000)
})

test('an app that does not take its big jobs holds up only itself', async (t) => {
  const { db, url } = await freshDb()
  const open = new Set<net.Socket>()
  const stuck = net.createServer((c) => { open.add(c); c.resume().on('error', () => {}).on('close', () => open.delete(c)) }) // takes the connection and never says a word
  await new Promise<void>((r) => stuck.listen(0, '127.0.0.1', r))
  t.after(() => { stuck.close(); open.forEach((c) => c.destroy()) })
  const quick = await app()
  const a = await addApp(db, 'a', `https://127.0.0.1:${(stuck.address() as AddressInfo).port}`), b = await addApp(db, 'b', quick.url)
  const s = await service(url, { SEND_S: '8', BACKOFF_S: '60' })
  await call(s, a.key, 'PUT', '/v1/queues/q', { concurrency: 20 })
  for (let i = 0; i < 10; i++) assert.equal((await call(s, a.key, 'POST', '/v1/jobs', { queue: 'q', path: '/w', payload: big })).status, 201)
  await until(() => open.size === 4)
  await call(s, b.key, 'POST', '/v1/jobs', { queue: 'q', path: '/w', payload: big })
  await until(() => quick.hits.length === 1, 3000)
  assert.equal(open.size, 4, 'its share')
  // Those that got no turn go back in line and it costs them nothing.
  await until(async () => await count(db, `last_error LIKE 'waited too long%' AND attempt > 0`) >= 6, 7000)
  assert.equal(await count(db, `last_error LIKE 'waited too long%' AND (failures > 0 OR deferrals > 0)`), 0)
  // The stuck ones end long before their timeout_s of 60 s or more, as failed attempts, and the next get a turn.
  await until(async () => await count(db, `last_error LIKE 'the app did not take the whole request%' AND failures = 1`) >= 4, 8000)
  await until(() => open.size === 4, 8000)
})

test('a big request that is held up in the database: a short line, a clear answer, small requests go on', async (t) => {
  const { db, url } = await freshDb()
  const a = await addApp(db, 'a', 'http://127.0.0.1:1'), b = await addApp(db, 'b', 'http://127.0.0.1:1')
  const s = await service(url)
  const add = (key: string, payload: string) => call(s, key, 'POST', '/v1/jobs', { queue: 'q', path: '/w', payload, delay_s: 3600 })
  await add(a.key, 'first') // makes the queue
  const lock = new pg.Client({ connectionString: url })
  await lock.connect()
  t.after(() => lock.end()) // also when a check fails: open, it would keep this process alive
  await lock.query('BEGIN')
  await lock.query('SELECT 1 FROM queues WHERE app_id = $1 FOR UPDATE', [a.id]) // adding to it has to wait now
  const answers: number[] = []
  const all = Array.from({ length: 11 }, () => add(a.key, big).then((r) => answers.push(r.status))) // one at work, ten in line
  await sleep(500)
  assert.deepEqual(answers, [])
  const res = await fetch(s.url + '/v1/jobs', { method: 'POST', headers: { authorization: 'Bearer ' + a.key }, body: JSON.stringify({ queue: 'q', path: '/w', payload: big }) })
  assert.deepEqual([res.status, res.headers.get('retry-after')], [503, '5'])
  // Everything but adding jobs takes a small body only, so it never stands in that line.
  assert.equal((await call(s, a.key, 'POST', '/v1/jobs/cancel', { queue: 'none', key: 'k' })).status < 500, true)
  assert.equal((await call(s, a.key, 'POST', '/v1/jobs/cancel', { queue: 'q', key: big })).status, 413)
  assert.equal((await call(s, a.key, 'PUT', '/v1/schedules/s', { cron: '0 0 * * *', timezone: 'UTC', queue: 'q', path: '/w', payload: big })).status, 413)
  assert.equal((await add(b.key, big)).status, 201) // while the other app's is still at work
  await lock.query('COMMIT')
  await Promise.all(all)
  assert.deepEqual(answers, Array(11).fill(201))
})

test('an app whose requests are all stuck in the database: others and /health go on, its own get 503', async (t) => {
  const { db, url } = await freshDb()
  const a = await addApp(db, 'a', 'http://127.0.0.1:1'), b = await addApp(db, 'b', (await app()).url)
  const s = await service(url)
  const add = (key: string) => call(s, key, 'POST', '/v1/jobs', { queue: 'q', path: '/w' })
  await add(a.key)
  const lock = new pg.Client({ connectionString: url })
  await lock.connect()
  t.after(() => lock.end()) // also when a check fails: open, it would keep this process alive
  await lock.query('BEGIN')
  await lock.query('SELECT 1 FROM queues WHERE app_id = $1 FOR UPDATE', [a.id])
  const answers: number[] = []
  const all = Array.from({ length: 50 }, () => add(a.key).then((r) => answers.push(r.status)))
  await sleep(300)
  const at = Date.now()
  assert.equal((await add(b.key)).status, 201, s.log())
  assert.equal((await fetch(s.url + '/health')).status, 200, s.log())
  await until(async () => await count(db, `state = 'done'`) === 1, 3000)
  assert.ok(Date.now() - at < 3000)
  assert.deepEqual(answers, [])
  await until(() => answers.length) // the database gives up on a statement after 10 s
  await lock.query('COMMIT')
  await Promise.all(all)
  assert.deepEqual([...new Set(answers)].filter((x) => x !== 201), [503])
})

test('bodies on their way in have a memory budget, given back however the request ends', async () => {
  const { db, url } = await freshDb()
  const a = await addApp(db, 'a', 'http://127.0.0.1:1'), b = await addApp(db, 'b', 'http://127.0.0.1:1')
  const s = await service(url, { BODY_S: '3' })
  const mb = JSON.stringify({ queue: 'q', path: '/w', delay_s: 3600 }) + ' '.repeat(1_000_000)
  const add = (key: string, body = mb) => call(s, key, 'POST', '/v1/jobs', body)
  /** Twenty uploads that stop one byte short, and what each was told so far. */
  const hold = async () => {
    const held = Array.from({ length: 20 }, () => {
      const c = net.connect(Number(new URL(s.url).port), '127.0.0.1'), one = { c, told: '' }
      c.on('error', () => {}).on('data', (d) => { one.told += d })
      c.write(`POST /v1/jobs HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer ${a.key}\r\nContent-Length: ${mb.length + 1}\r\n\r\n${mb}`)
      return one
    })
    // A refused upload is told 503, or finds its connection cut when it was still sending.
    const open = () => held.filter((h) => !h.told && !h.c.destroyed).length
    await until(() => open() <= 8, 2000, open)
    assert.match(held.find((h) => h.told)!.told, / 503 [^]*retry-after: 5/i)
    assert.ok(open() >= 6, 'up to its share they are taken')
    return held
  }
  // More than the budget in all, one after the other: works only if each gives back what it took.
  const again = async () => { for (let i = 0; i < 10; i++) assert.equal((await add(a.key)).status, 201) }

  const cut = await hold()
  assert.equal((await add(b.key)).status, 201) // the budget is per app
  cut.forEach((h) => h.c.destroy())
  await sleep(200)
  await again()
  for (let i = 0; i < 10; i++) assert.equal((await add(a.key, 'x' + mb)).status, 400)
  await again()
  const slow = await hold()
  await until(() => slow.every((h) => h.c.destroyed), 8000) // BODY_S is over
  assert.ok(slow.some((h) => h.told.includes(' 408 ')))
  await again()
})
