import http from 'node:http'
import https from 'node:https'
import type { Claimed } from './jobs.ts'
import { sign, targetUrl } from './target.ts'

const MAX_RESPONSE = 16 * 1024
const MAX_RETRY_AFTER_S = 86_400

export type Outcome = { ok: true } | { ok: false; error: string; retryAfterS?: number }

/** POSTs one job to its app. Never throws. `signal` ends it, also in the middle of the answer.
 * `sent` is called once the job is out of our memory and only the answer is still to come. */
export async function deliver(job: Claimed, signal: AbortSignal, sent = () => {}): Promise<Outcome> {
  let status = 0, text = ''
  try {
    signal.throwIfAborted() // before anything goes out: the payload may not be there
    // node:http and not fetch: it follows no redirects and has no time limits of its own.
    const url = targetUrl(job.base_url, job.path)
    // The payload goes in as the text it came as, so big numbers stay what they were.
    const body = Buffer.from(`{"id":${job.id},"queue":${JSON.stringify(job.queue)},"key":${job.key ? JSON.stringify(job.key) : null},"attempt":${job.attempt},"payload":${job.payload}}`)
    job.payload = null
    const timestamp = String(Math.floor(Date.now() / 1000))
    const response = await new Promise<http.IncomingMessage>((resolve, reject) => {
      const request = (url.protocol === 'https:' ? https : http).request(url, {
        method: 'POST', agent: false, signal,
        headers: {
          'content-type': 'application/json', 'content-length': body.length, 'user-agent': 'jobferry',
          'x-queue-timestamp': timestamp, 'x-queue-signature': sign(job.secret, timestamp, url.pathname, body),
        },
      }, resolve)
      request.on('error', reject)
      request.on('finish', sent)
      request.end(body)
    })
    status = response.statusCode!
    const chunks: Buffer[] = []
    let size = 0
    for await (const chunk of response) { // leaving the loop early closes the connection
      chunks.push(chunk)
      if ((size += chunk.length) >= MAX_RESPONSE) break
    }
    text = Buffer.concat(chunks).subarray(0, MAX_RESPONSE).toString()
  } catch (e: any) {
    // Once the app has said 2xx the job is done, also when the rest of the answer never came.
    if (!(status >= 200 && status < 300)) return { ok: false, error: signal.aborted ? String(signal.reason) : `no answer: ${e.code ?? e.message}` }
  }
  if (status >= 200 && status < 300) return { ok: true }
  let retryAfterS: number | undefined
  if (status === 429 || status === 503) {
    try {
      const s = JSON.parse(text)?.retry_after_s
      if (typeof s === 'number' && s >= 0) retryAfterS = Math.min(Math.max(s, 1), MAX_RETRY_AFTER_S)
    } catch { /* not JSON: an ordinary failure */ }
  }
  // Postgres text cannot hold a NUL. One in here would make the write of the result fail for ever.
  return { ok: false, error: `HTTP ${status}: ${text.slice(0, 500)}`.replaceAll('\0', ''), retryAfterS }
}
