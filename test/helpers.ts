import { spawn, type ChildProcess } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import { setTimeout as sleep } from 'node:timers/promises'
import { hashKey } from '../src/api.ts'
import { connect, migrate, type Db } from '../src/db.ts'

export { sleep }
export const PASSWORD = 'test-password-long-enough'
const cleanups: (() => unknown)[] = []
export const cleanUp = async () => { for (const c of cleanups.splice(0).reverse()) await c() }

/** An empty database of its own on the test server. */
export async function freshDb(): Promise<{ url: string; db: Db }> {
  const admin = process.env.TEST_DATABASE_URL
  if (!admin) throw new Error('run the tests with npm test, or set TEST_DATABASE_URL')
  const name = 'q_' + randomBytes(6).toString('hex')
  const root = connect(admin, 1)
  await root.query(`CREATE DATABASE ${name}`)
  await root.end()
  const url = admin.replace(/\/[^/?]+(\?|$)/, `/${name}$1`)
  await migrate(url)
  const db = connect(url, 5)
  cleanups.push(() => db.end())
  return { url, db }
}

export async function addApp(db: Db, name: string, baseUrl: string) {
  const key = 'sq_' + randomBytes(16).toString('hex'), secret = 'sqs_' + randomBytes(16).toString('hex')
  const [{ id }] = await db.query('INSERT INTO apps (name, base_url, key_hash, secret) VALUES ($1, $2, $3, $4) RETURNING id', [name, baseUrl, hashKey(key), secret])
  return { id: id as number, key, secret }
}

export type Hit = { path: string; headers: http.IncomingHttpHeaders; raw: string; body: any; at: number }
/** The app's side: a server that records what it gets. */
export async function app(answer: (hit: Hit, res: http.ServerResponse) => unknown = (_, res) => res.end('{}')) {
  const hits: Hit[] = []
  const server = http.createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const c of req) chunks.push(c)
    const raw = Buffer.concat(chunks).toString()
    const hit = { path: req.url!, headers: req.headers, raw, body: raw ? JSON.parse(raw) : null, at: Date.now() }
    hits.push(hit)
    await answer(hit, res)
  })
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r))
  cleanups.push(() => { server.close(); server.closeAllConnections() })
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, hits }
}

export type Service = { url: string; proc: ChildProcess; log: () => string; exited: Promise<number | null> }
/** The real service in a process of its own, with short times. */
export async function service(databaseUrl: string, env: Record<string, string> = {}): Promise<Service> {
  // The heap flags of the Dockerfile: a request that needs more memory than production has must fail here too.
  const proc = spawn(process.execPath, ['--max-semi-space-size=1', '--max-old-space-size=64', new URL('../src/main.ts', import.meta.url).pathname], {
    env: { PATH: process.env.PATH, DATABASE_URL: databaseUrl, STATUS_PASSWORD: PASSWORD, PORT: '0', LEASE_S: '3', BACKOFF_S: '0.2', ...env }, stdio: ['ignore', 'pipe', 'pipe'],
  })
  let log = ''
  proc.stdout.on('data', (d) => { log += d })
  proc.stderr.on('data', (d) => { log += d })
  const exited = new Promise<number | null>((r) => proc.on('exit', r))
  cleanups.push(() => { proc.kill('SIGKILL'); return exited })

  await until(() => /listening on (\d+)/.test(log) || proc.exitCode !== null, 10_000, () => log)
  return { url: `http://127.0.0.1:${/listening on (\d+)/.exec(log)?.[1]}`, proc, log: () => log, exited }
}

/** The copy with the most running jobs, and how many: with a queue's limit full, one copy can hold all of them. */
export async function busiest(copies: Service[]) {
  const n = await Promise.all(copies.map(async (c) => (await (await fetch(c.url + '/health')).json() as { running: number }).running))
  const running = Math.max(...n)
  return { i: n.indexOf(running), running }
}

export async function call(s: { url: string }, key: string, method: string, path: string, body?: unknown) {
  const res = await fetch(s.url + path, {
    method, headers: { authorization: 'Bearer ' + key, 'content-type': 'application/json' }, body: body === undefined ? undefined : typeof body === 'string' ? body : JSON.stringify(body),
  })
  const text = await res.text()
  return { status: res.status, body: JSON.parse(text), text }
}

export async function until(ok: () => unknown, ms = 15_000, why: () => unknown = () => '') {
  const end = Date.now() + ms
  while (!(await ok())) {
    if (Date.now() > end) throw new Error(`waited ${ms} ms for: ${ok}\n${JSON.stringify(await why())}`)
    await sleep(25)
  }
}

export const count = async (db: Db, where: string) => (await db.query(`SELECT count(*) AS n FROM jobs WHERE ${where}`))[0].n as number
