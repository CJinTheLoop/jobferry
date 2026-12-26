import { createHmac } from 'node:crypto'

// An allowlist, so there is nothing to decode or escape: no %, \, @, :, ? or #, no empty segment.
const PATH = /^(\/[A-Za-z0-9._~-]+)+$/

export function targetUrl(baseUrl: string, path: string): URL {
  if (path.length > 500 || !PATH.test(path) || path.split('/').some((s) => s === '.' || s === '..'))
    throw new Error('path must look like /queue/score: letters, digits and . _ ~ - between single slashes')
  const url = new URL(baseUrl + path)
  if (url.href !== baseUrl + path) throw new Error('path leaves the base URL')
  return url
}

export function checkBaseUrl(raw: string): string {
  const url = new URL(raw)
  const clean = url.href.replace(/\/$/, '')
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash || clean.endsWith('/'))
    throw new Error('base URL must be http(s)://host[:port][/prefix], without a login, ? or #')
  targetUrl(clean, '/x')
  return clean
}

/** The path is signed too, so a delivery that somebody caught cannot be sent to another route of the app. */
export const sign = (secret: string, timestamp: string, path: string, body: string | Buffer) =>
  createHmac('sha256', secret).update(`${timestamp}.${path}.`).update(body).digest('hex')
