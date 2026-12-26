import assert from 'node:assert/strict'
import { test } from 'node:test'
import { nextRun } from '../src/cron.ts'
import { gate } from '../src/gate.ts'
import { checkBaseUrl, targetUrl } from '../src/target.ts'

const runs = (cron: string, zone: string, from: string, n: number) => {
  const out: string[] = []
  for (let t = new Date(from); out.length < n;) { t = nextRun(cron, zone, t); out.push(t.toISOString().slice(0, 16)) }
  return out
}

test('cron: ordinary times', () => {
  assert.deepEqual(runs('*/20 * * * *', 'UTC', '2026-01-01T00:00:00Z', 3), ['2026-01-01T00:20', '2026-01-01T00:40', '2026-01-01T01:00'])
  assert.deepEqual(runs('0 9 * * 1-5', 'Europe/Berlin', '2026-01-02T12:00:00Z', 2), ['2026-01-05T08:00', '2026-01-06T08:00'])
  assert.deepEqual(runs('30 0 1,15 * *', 'Asia/Kolkata', '2026-01-01T00:00:00Z', 2), ['2026-01-14T19:00', '2026-01-31T19:00'])
  assert.deepEqual(runs('0 0 29 2 *', 'UTC', '2026-01-01T00:00:00Z', 1), ['2028-02-29T00:00'])
  assert.deepEqual(runs('0 0 13 * 5', 'UTC', '2026-02-01T00:00:00Z', 2), ['2026-02-06T00:00', '2026-02-13T00:00'], 'either day field is enough')
  assert.deepEqual(runs('0 0 * * 7', 'UTC', '2026-01-01T00:00:00Z', 1), ['2026-01-04T00:00'], '7 is Sunday')
})

test('cron: clock changes', () => {
  // Berlin, 29 March 2026: 02:00 becomes 03:00. 25 October 2026: 03:00 becomes 02:00.
  const z = 'Europe/Berlin'
  assert.deepEqual(runs('30 2 * * *', z, '2026-03-28T00:00:00Z', 3), ['2026-03-28T01:30', '2026-03-29T01:30', '2026-03-30T00:30'], 'a skipped time runs once, an hour later')
  assert.deepEqual(runs('30 2 * * *', z, '2026-10-24T12:00:00Z', 2), ['2026-10-25T00:30', '2026-10-26T01:30'], 'a time that comes twice runs once')
  assert.deepEqual(runs('0 * * * *', z, '2026-10-24T23:30:00Z', 4), ['2026-10-25T00:00', '2026-10-25T01:00', '2026-10-25T02:00', '2026-10-25T03:00'], 'hourly stays hourly in autumn')
  assert.deepEqual(runs('0 * * * *', z, '2026-03-28T23:30:00Z', 3), ['2026-03-29T00:00', '2026-03-29T01:00', '2026-03-29T02:00'], 'and in spring')
  assert.deepEqual(runs('0 9 * * *', z, '2026-03-28T00:00:00Z', 2), ['2026-03-28T08:00', '2026-03-29T07:00'], '9 in the morning stays 9')
})

test('cron: refuses what it cannot run', () => {
  for (const bad of ['', '* * * *', '60 * * * *', '* 24 * * *', '*/0 * * * *', '5-1 * * * *', 'a * * * *', '* * * * MON', '0 0 31 2 *', '* * * * * *', '-1 * * * *'])
    assert.throws(() => nextRun(bad, 'UTC', new Date()), Error, bad)
  assert.throws(() => nextRun('* * * * *', 'Mars/Base', new Date()))
})

test('a path cannot leave the base URL', () => {
  const base = 'http://app:8000/queue'
  assert.equal(targetUrl(base, '/score/v1.2/a_b-c~d').href, 'http://app:8000/queue/score/v1.2/a_b-c~d')
  for (const bad of ['', '/', 'x', '//evil.com', '/a//b', '/..', '/../admin', '/a/../../b', '/a/..', '/.', '/./a', '/%2e%2e/admin', '/%2E%2E', '/a%2f..%2fb', '/%252e%252e',
    '@evil.com', '/@evil.com', '.evil.com', ':80@evil.com/', '\\evil.com', '/\\evil.com', '/a\\..\\b', 'http://evil.com', 'https:evil.com', '/a?x=1', '/a#b', '/a b', '/a\n', '\n/a',
    '/a\t', '/a\0', '/a\r\nHost: evil', '/ä', '/．．/a', '/a/', '/a;b', '/' + 'a'.repeat(500)])
    assert.throws(() => targetUrl(base, bad), Error, JSON.stringify(bad))
})

test('a base URL is a plain address', () => {
  assert.equal(checkBaseUrl('http://api:8000/'), 'http://api:8000')
  assert.equal(checkBaseUrl('https://Example.com/x'), 'https://example.com/x')
  for (const bad of ['ftp://x', 'http://u:p@x', 'http://x?a=1', 'http://x#a', 'x', 'http://x//', 'file:///etc/passwd']) assert.throws(() => checkBaseUrl(bad), Error, bad)
})

test('gate: a share for each app, a limit on waiting and on the line', async () => {
  const enter = gate(3, 2, 50, 1)
  const [one, two] = [await enter(1), await enter(1)]
  const third = enter(1) // has to wait, although one place is free
  assert.equal(await enter(1), null, 'one in line already')
  const other = await enter(2)
  assert.ok(one && two && other, 'the other app passes the line')
  assert.equal(await third, null, 'waited too long')
  const again = enter(1)
  one(); one() // the second call must not free a second place
  assert.ok(await again)
  assert.equal(await enter(1), null)
})
