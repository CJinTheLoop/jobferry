// Register an app. The key and the secret are shown once: save them in the password manager.
import { randomBytes } from 'node:crypto'
import { hashKey } from './api.ts'
import { connect, migrate } from './db.ts'
import { checkBaseUrl } from './target.ts'

const USAGE = `npm run cli -- list
npm run cli -- add <name> <base url>    http://myapp:8000
npm run cli -- url <name> <base url>    move an app to another address
npm run cli -- rotate <name>            new key and new secret; the old ones stop at once`

const [command, name, url] = process.argv.slice(2)
const databaseUrl = process.env.DATABASE_URL
if (!databaseUrl) { console.error('DATABASE_URL is missing'); process.exit(1) }
const secrets = () => ({ key: 'sq_' + randomBytes(32).toString('base64url'), secret: 'sqs_' + randomBytes(32).toString('base64url') })
const show = (s: { key: string; secret: string }) => console.log(`Shown once, save them now.\nAPI key:        ${s.key}\nSigning secret: ${s.secret}`)

await migrate(databaseUrl)
const db = connect(databaseUrl, 1)
try {
  if (command === 'list') console.table(await db.query('SELECT name, base_url, created_at FROM apps ORDER BY name'))
  else if (command === 'add' && /^[a-z0-9-]{1,50}$/.test(name ?? '') && url) {
    const s = secrets()
    await db.query('INSERT INTO apps (name, base_url, key_hash, secret) VALUES ($1, $2, $3, $4)', [name, checkBaseUrl(url), hashKey(s.key), s.secret])
    show(s)
  } else if (command === 'url' && name && url) {
    const [app] = await db.query('UPDATE apps SET base_url = $2 WHERE name = $1 RETURNING name', [name, checkBaseUrl(url)])
    if (!app) throw new Error('No such app.')
    console.log('Saved.')
  } else if (command === 'rotate' && name) {
    const s = secrets()
    const [app] = await db.query('UPDATE apps SET key_hash = $2, secret = $3 WHERE name = $1 RETURNING name', [name, hashKey(s.key), s.secret])
    if (!app) throw new Error('No such app.')
    show(s)
  } else { console.error(USAGE); process.exitCode = 1 }
} catch (e: any) {
  console.error(e.code === '23505' ? 'That app exists already.' : e.message)
  process.exitCode = 1
} finally { await db.end() }
