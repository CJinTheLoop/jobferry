// Runs a command with a throwaway Postgres: node test/pg.ts node --test ...
// PG_BIN: folder with initdb and postgres. PG_TMP: where its data goes. PG_OPTS: extra server settings.
// If TEST_DATABASE_URL is already set, that server is used (tests create their own databases in it).
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { mkdtempSync, openSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const [cmd, ...args] = process.argv.slice(2)
const env = { ...process.env }
let stop = () => {}
if (!env.TEST_DATABASE_URL) {
  const bin = (name: string) => (env.PG_BIN ? join(env.PG_BIN, name) : name)
  if (spawnSync(bin('initdb'), ['--version']).error) throw new Error('Set PG_BIN to a folder with initdb and postgres')
  const dir = mkdtempSync(join(env.PG_TMP ?? tmpdir(), 'jobferry-pg-'))
  execFileSync(bin('initdb'), ['-D', join(dir, 'data'), '-U', 'postgres', '-A', 'trust', '-E', 'UTF8', '--no-locale'], { stdio: 'ignore' })
  const log = openSync(join(dir, 'log'), 'w')
  // Socket only: no port, so it cannot clash with another server. A service opens up to 20 connections, and the
  // test files run several at a time: 100 was not always enough.
  const options = ['-D', join(dir, 'data'), '-k', dir, '-c', 'listen_addresses=', '-c', 'max_connections=200', ...(env.PG_OPTS ?? '').split(' ').filter(Boolean)]
  const pg = spawn(bin('postgres'), options, { stdio: ['ignore', log, log] })
  stop = () => { pg.kill('SIGINT'); pg.once('exit', () => rmSync(dir, { recursive: true })) }
  for (let i = 0; spawnSync(bin('pg_isready'), ['-q', '-h', dir]).status !== 0; i++) {
    if (i > 100) throw new Error('Postgres did not start, see ' + dir)
    await new Promise((r) => setTimeout(r, 100))
  }
  env.TEST_DATABASE_URL = `postgres://postgres@localhost/postgres?host=${dir}`
  env.PG_PID = String(pg.pid)
}
const child = spawn(cmd, args, { stdio: 'inherit', env })
for (const s of ['SIGINT', 'SIGTERM'] as const) process.on(s, () => child.kill(s))
child.on('exit', (code) => { process.exitCode = code ?? 1; stop() })
