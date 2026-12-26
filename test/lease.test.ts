// The queries on their own, without a service that hides a mistake by trying again.
import assert from 'node:assert/strict'
import { after, test } from 'node:test'
import { claim, enqueue, finish, giveBack, reap, renew } from '../src/jobs.ts'
import { addApp, cleanUp, freshDb, sleep } from './helpers.ts'

after(cleanUp)

test('an old lease can do nothing once another copy has the job', async () => {
  const { db } = await freshDb()
  const a = await addApp(db, 'a', 'http://127.0.0.1:1')
  await enqueue(db, a.id, [{ queue: 'q', path: '/w', payload: '1' }] as any)
  const [old] = await claim(db, 'one', 10, 10, {}, 0.05)
  assert.deepEqual(await claim(db, 'two', 10, 10, {}, 30), [], 'not while the lease runs')
  await sleep(100)
  assert.equal((await reap(db, 1)).length, 1)
  const [now] = await claim(db, 'two', 10, 10, {}, 30)
  assert.deepEqual([now.id, old.attempt, now.attempt], [old.id, 1, 2])
  assert.deepEqual(await renew(db, [old], 30), [])
  assert.deepEqual(await finish(db, old), [])
  assert.deepEqual(await giveBack(db, [old], { error: 'late', backoffS: 1 }), [])
  assert.equal((await reap(db, 1)).length, 0)
  assert.equal((await finish(db, now)).length, 1)
})

test('customers at their own limit are passed over and keep their place', async () => {
  const { db } = await freshDb()
  const a = await addApp(db, 'a', 'http://127.0.0.1:1')
  const add = (key: string, n: number) => enqueue(db, a.id, Array.from({ length: n }, () => ({ queue: 'q', key, path: '/w', payload: '1' })) as any)
  await add('x', 5)
  await db.query('UPDATE queues SET concurrency = 3, per_key_concurrency = 2')
  assert.equal((await claim(db, 'one', 10, 10, {}, 30)).length, 2, 'x gets its 2')
  await db.query(`UPDATE lanes SET turn_at = now() - interval '1 minute'`) // x is first in line again
  await add('y', 1)
  assert.deepEqual((await claim(db, 'one', 10, 10, {}, 30)).map((j) => j.key), ['y'])
  assert.ok((await db.query(`SELECT turn_at < now() - interval '30 seconds' AS first FROM lanes WHERE key = 'x'`))[0].first)
})

test('no index that claim_jobs could take by mistake', async () => {
  // Without statistics the planner once took a full index on (queue_id, state) and read the whole
  // backlog at every claim. It happens at some table sizes only, so look at the indexes themselves;
  // "npm run load fair" measures what is read.
  const { db } = await freshDb()
  const full = await db.query(`SELECT i.indexrelid::regclass::text AS name FROM pg_index i
    JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
    WHERE i.indrelid = 'jobs'::regclass AND i.indpred IS NULL AND a.attname <> 'id'`)
  assert.deepEqual(full, [])
})

test('the cap for one app counts all its queues, also those claimed in the same call', async () => {
  const { db } = await freshDb()
  const a = await addApp(db, 'a', 'http://127.0.0.1:1'), b = await addApp(db, 'b', 'http://127.0.0.1:1')
  for (const queue of ['q1', 'q2', 'q3', 'q4']) await enqueue(db, a.id, Array.from({ length: 5 }, () => ({ queue, path: '/w', payload: '1' })) as any)
  await enqueue(db, b.id, [{ queue: 'q1', path: '/w', payload: '1' }] as any)
  const got = await claim(db, 'one', 10, 6, { [a.id]: 2 }, 30)
  assert.deepEqual([got.filter((j) => j.app_id === a.id).length, got.filter((j) => j.app_id === b.id).length], [4, 1])
})
