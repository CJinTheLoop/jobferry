import { createHash, createHmac, timingSafeEqual } from 'node:crypto'
import type http from 'node:http'
import { readBody } from './api.ts'
import { log, type Db } from './db.ts'
import { Refused, retry, stats } from './jobs.ts'

const hash = (s: string) => createHash('sha256').update(s).digest()
const same = (a: string, b: string) => timingSafeEqual(hash(a), hash(b)) // equal lengths, so constant time
const esc = (v: unknown) => String(v ?? '').replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`)
const ago = (s: number) => (s < 120 ? `${s} s` : s < 7200 ? `${Math.round(s / 60)} min` : `${Math.round(s / 3600)} h`)

const CSS = `body{font:15px/1.5 system-ui,sans-serif;margin:2rem auto;max-width:76rem;padding:0 1rem;color:#1b1f24;background:#fff}
h1{font-size:1.4rem}h2{font-size:1.1rem;margin-top:2rem}.scroll{overflow-x:auto}table{border-collapse:collapse;width:100%}
th,td{text-align:left;padding:.4rem .7rem;border-bottom:1px solid #dde1e6;vertical-align:top}.n{text-align:right;font-variant-numeric:tabular-nums}
.bad{color:#b42318;font-weight:600}td.err{min-width:16rem;max-width:34rem;overflow-wrap:anywhere;font-size:.9em}button{font:inherit;padding:.2rem .8rem;cursor:pointer}`

const QUEUES: [string, (q: any) => string][] = [
  ['App', (q) => esc(q.app)], ['Queue', (q) => esc(q.queue) + (q.paused ? ' <b>(paused)</b>' : '')],
  ['Waiting', (q) => q.waiting], ['Due now', (q) => q.due], ['Running', (q) => `${q.running} of ${q.concurrency}`], ['Oldest wait', (q) => ago(q.oldest_wait_s)],
  ['Done, last hour', (q) => q.done_last_hour], ['Dead, last hour', (q) => q.dead_last_hour], ['Dead', (q) => (q.dead ? `<span class="bad">${q.dead}</span>` : '0')],
]

async function page(db: Db, csrf: string) {
  const [queues, dead] = await Promise.all([stats(db, null), db.query(`
    SELECT j.id, a.name AS app, q.name AS queue, j.key, j.path, j.attempt, j.last_error, j.finished_at FROM jobs j
      JOIN queues q ON q.id = j.queue_id JOIN apps a ON a.id = q.app_id
    WHERE j.state = 'dead' AND j.finished_at IS NOT NULL ORDER BY j.finished_at DESC LIMIT 100`)])
  return `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><meta http-equiv="refresh" content="30">
<title>Job queue</title><style>${CSS}</style><h1>Job queue</h1>
<div class="scroll"><table><tr>${QUEUES.map(([h], i) => `<th${i > 1 ? ' class="n"' : ''}>${h}</th>`).join('')}</tr>
${queues.map((q) => `<tr>${QUEUES.map(([, cell], i) => `<td${i > 1 ? ' class="n"' : ''}>${cell(q)}</td>`).join('')}</tr>`).join('\n') || '<tr><td colspan="9">No queues yet.</td></tr>'}
</table></div>
<h2>Dead jobs (newest 100)</h2>
<div class="scroll"><table><tr><th>Job</th><th>App</th><th>Queue</th><th>Customer</th><th>Path</th><th>Deliveries</th><th>Died (UTC)</th><th>Last error</th><th></th></tr>
${dead.map((j) => `<tr><td>${j.id}</td><td>${esc(j.app)}</td><td>${esc(j.queue)}</td><td>${esc(j.key)}</td><td>${esc(j.path)}</td><td class="n">${j.attempt}</td>
<td>${j.finished_at.toISOString().slice(0, 16).replace('T', ' ')}</td><td class="err">${esc(j.last_error)}</td>
<td><form method="post" action="/retry"><input type="hidden" name="csrf" value="${csrf}"><button name="id" value="${j.id}" aria-label="Retry job ${j.id}">Retry</button></form></td></tr>`).join('\n') || '<tr><td colspan="9">None.</td></tr>'}
</table></div></html>`
}

export async function handleStatus(db: Db, password: string, wake: () => void, req: http.IncomingMessage, res: http.ServerResponse, url: URL) {
  // The browser sends the login with a form on any other site too, so a change also needs this token.
  const csrf = createHmac('sha256', password).update('csrf').digest('hex')
  res.setHeader('content-security-policy', `default-src 'none'; style-src 'sha256-${createHash('sha256').update(CSS).digest('base64')}'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'`)
  res.setHeader('x-content-type-options', 'nosniff')
  res.setHeader('referrer-policy', 'no-referrer')
  res.setHeader('cache-control', 'no-store')
  const send = (status: number, body: string, type = 'text/plain') => { res.writeHead(status, { 'content-type': type + '; charset=utf-8' }).end(body) }
  try {
    const login = Buffer.from(/^Basic (\S+)$/i.exec(req.headers.authorization ?? '')?.[1] ?? '', 'base64').toString()
    if (!same(login.slice(login.indexOf(':') + 1), password)) {
      res.setHeader('www-authenticate', 'Basic realm="jobferry", charset="UTF-8"')
      return send(401, 'A password is needed (any user name).')
    }
    if (req.method === 'GET' && url.pathname === '/') return send(200, await page(db, csrf), 'text/html')
    if (req.method === 'POST' && url.pathname === '/retry') {
      const form = new URLSearchParams((await readBody(req, 1000)).toString())
      if (!same(form.get('csrf') ?? '', csrf)) return send(403, 'Open the status page again and press Retry there.')
      const id = form.get('id') ?? ''
      if (!/^\d{1,15}$/.test(id)) return send(400, 'No such job.')
      await retry(db, null, Number(id))
      wake()
      res.setHeader('location', '/')
      return send(303, '')
    }
    send(404, 'No such page.')
  } catch (e: any) {
    if (!req.complete) res.setHeader('connection', 'close') // the rest of a body we do not want
    if (e instanceof Refused) return send(e.status, e.message)
    log('status page failed: ' + e.message)
    send(500, 'Something went wrong here, try again.')
  }
}
