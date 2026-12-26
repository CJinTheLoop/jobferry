// The examples as an app would run them. The Python one needs FastAPI: PYTHON=/path/to/venv/bin/python
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { createHmac } from 'node:crypto'
import { createServer, type AddressInfo } from 'node:net'
import { after, test } from 'node:test'
import { addApp, call, cleanUp, freshDb, service, until } from './helpers.ts'

after(cleanUp)
const cwd = new URL('../examples/', import.meta.url).pathname

async function freePort() {
  const s = createServer()
  await new Promise<void>((r) => s.listen(0, '127.0.0.1', r))
  const { port } = s.address() as AddressInfo
  await new Promise((r) => s.close(r))
  return port
}

const examples: [string, (port: number) => [string, string[]]][] = [['node', () => [process.execPath, ['handler.ts']]]]
if (process.env.PYTHON) examples.push(['python', (port) => [process.env.PYTHON!, ['-B', '-m', 'uvicorn', 'handler:app', '--port', String(port)]]])

for (const [name, command] of examples) test(`the ${name} example runs jobs and refuses what is not from the queue`, async (t) => {
  const { db, url } = await freshDb()
  const port = await freePort(), at = `http://127.0.0.1:${port}`
  const a = await addApp(db, 'a', at + '/queue')
  const [cmd, args] = command(port)
  const proc = spawn(cmd, args, { cwd, env: { PATH: process.env.PATH, QUEUE_SECRET: a.secret, PORT: String(port) } })
  t.after(() => { proc.kill('SIGKILL') })
  let log = ''
  proc.stdout.on('data', (d) => { log += d }); proc.stderr.on('data', (d) => { log += d })
  await until(() => fetch(at).then(() => true, () => false), 15_000, () => log)

  const s = await service(url)
  const job = { queue: 'score', path: '/score', key: 'cust', max_attempts: 1 }
  await call(s, a.key, 'POST', '/v1/jobs', [{ ...job, payload: { item: 'åäö' } }, { ...job, payload: { item: 2, busy: true } }])
  await until(async () => (await db.query(`SELECT count(*) AS n FROM jobs WHERE state = 'done'`))[0].n === 2, 15_000, () => db.query('SELECT state, last_error FROM jobs'))
  assert.equal(log.match(/scoring/g)?.length, 2, log)

  const post = async (secret: string, ageS: number, extra = '', path = '/queue/score') => {
    const body = '{"id":99,"queue":"q","key":null,"attempt":1,"payload":{}}', time = String(Math.floor(Date.now() / 1000) - ageS)
    const signature = createHmac('sha256', secret).update(`${time}.${path}.${body}`).digest('hex')
    return (await fetch(at + '/queue/score', { method: 'POST', body: body + extra, headers: { 'x-queue-timestamp': time, 'x-queue-signature': signature } })).status
  }
  assert.equal(await post(a.secret, 0), 200)
  assert.equal(await post('wrong', 0), 401)
  assert.equal(await post(a.secret, 0, ' '), 401)
  assert.equal(await post(a.secret, 3600), 401)
  assert.equal(await post(a.secret, 0, '', '/queue/other'), 401, 'signed for another path')
  assert.equal((await fetch(at + '/queue/score', { method: 'POST', body: '{}' })).status, 401)
  assert.equal((await fetch(at + '/queue/score', { method: 'POST', body: '{}', headers: { 'x-queue-signature': 'zz', 'x-queue-timestamp': 'x' } })).status, 401)
})
