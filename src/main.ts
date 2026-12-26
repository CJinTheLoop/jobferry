import http from 'node:http'
import { handleApi } from './api.ts'
import { readConfig } from './config.ts'
import { connect, log, migrate } from './db.ts'
import { handleStatus } from './status.ts'
import { startWorker } from './worker.ts'

const config = readConfig()
await migrate(config.databaseUrl)
const db = connect(config.databaseUrl)
const apiDb = connect(config.databaseUrl) // its own connections, so a flood of requests cannot stop the worker or /health
const worker = startWorker(db, config)

const server = http.createServer({ requestTimeout: config.bodyS * 1000, connectionsCheckingInterval: config.bodyS * 500 }, async (req, res) => {
  // Sent in pieces of one byte, a body takes a hundred times its size inside Node, before our code can count it.
  if (req.headers['transfer-encoding']) return void res.writeHead(411, { 'content-type': 'application/json', connection: 'close' }).end('{"error":"send the body with a Content-Length, not chunked"}')
  // A path like //x is not an absolute URL here, so give it a base and keep only what is asked for.
  const url = URL.parse('http://local' + req.url)
  if (!url) return void res.writeHead(400).end()
  if (url.pathname === '/health') {
    const ok = worker.healthy() && await db.query('SELECT 1').then(() => true, () => false)
    return void res.writeHead(ok ? 200 : 503, { 'content-type': 'application/json' }).end(JSON.stringify({ ok, running: worker.running() }))
  }
  if (url.pathname.startsWith('/v1/')) return handleApi(apiDb, worker.wake, req, res, url)
  return handleStatus(db, config.statusPassword, worker.wake, req, res, url)
})
server.maxConnections = 256 // each open request holds memory before our code can refuse it: 800 at once ran past the 256 MB
server.listen(config.port, () => log(`listening on ${(server.address() as any).port}`))

let stopping = false
for (const signal of ['SIGTERM', 'SIGINT'] as const) process.on(signal, async () => {
  if (stopping) return
  stopping = true
  log(`${signal}: finishing ${worker.running()} running jobs`)
  await worker.stop() // the API answers until the end, so apps can still add jobs
  server.close()
  server.closeAllConnections()
  await Promise.all([db.end(), apiDb.end()])
  log('stopped')
  process.exit(0)
})
