// A plain Node server that runs jobs from jobferry. QUEUE_SECRET=sqs_... PORT=8000 node handler.ts
import { createHmac, timingSafeEqual } from 'node:crypto'
import { createServer, type IncomingHttpHeaders } from 'node:http'

const secret = process.env.QUEUE_SECRET
if (!secret) throw new Error('QUEUE_SECRET is missing')

// Over the path and the raw body, before it is parsed. In Express: express.raw({ type: '*/*' }) on these routes.
function fromQueue(path: string, headers: IncomingHttpHeaders, body: Buffer) {
  const timestamp = String(headers['x-queue-timestamp'])
  const good = createHmac('sha256', secret!).update(`${timestamp}.${path}.`).update(body).digest()
  const given = Buffer.from(String(headers['x-queue-signature']), 'hex')
  return given.length === good.length && timingSafeEqual(given, good) && Math.abs(Date.now() / 1000 - Number(timestamp)) < 300
}

const done = new Set<number>() // in a real app: a unique column in your database

createServer(async (req, res) => {
  const answer = (status: number, body: object) => res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body))
  try {
    const chunks: Buffer[] = []
    for await (const chunk of req) chunks.push(chunk)
    const body = Buffer.concat(chunks)
    if (req.method !== 'POST' || req.url !== '/queue/score') return answer(404, {})
    if (!fromQueue(req.url, req.headers, body)) return answer(401, { error: 'bad signature' })
    const job = JSON.parse(body.toString()) // id, queue, key, attempt, payload
    if (done.has(job.id)) return answer(200, {}) // delivery is at least once, so the same job can come again
    if (job.payload.busy && job.attempt === 1) return answer(429, { retry_after_s: 1 }) // wait, without using up an attempt
    console.log('scoring', job.payload, 'for', job.key)
    done.add(job.id)
    answer(200, {}) // 2xx = done, anything else = tried again later
  } catch (e) {
    console.error(e)
    answer(500, {})
  }
}).listen(Number(process.env.PORT ?? 8000))
