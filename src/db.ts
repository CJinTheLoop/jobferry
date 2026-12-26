import { readFileSync } from 'node:fs'
import pg from 'pg'

pg.types.setTypeParser(pg.types.builtins.INT8, Number) // ids and counts, far below 2^53

export type Db = ReturnType<typeof connect>

export function connect(url: string, max = 10) {
  const pool = new pg.Pool({ connectionString: url, max, connectionTimeoutMillis: 5_000, statement_timeout: 10_000, query_timeout: 11_000 })
  pool.on('error', (e) => log('database connection lost: ' + e.message)) // without a listener this ends the process
  return {
    // Two batches that touch the same rows in another order can deadlock. Postgres ends one; run it again.
    async query<T extends pg.QueryResultRow = any>(sql: string, args: unknown[] = []): Promise<T[]> {
      for (let i = 0; ; i++) {
        try { return (await pool.query<T>(sql, args)).rows } catch (e: any) { if (e.code !== '40P01' || i === 4) throw e }
      }
    },
    end: () => pool.end(),
  }
}

export async function migrate(url: string) {
  const client = new pg.Client({ connectionString: url })
  await client.connect()
  try {
    // One simple query is one transaction, so the lock covers all of it.
    await client.query('SELECT pg_advisory_xact_lock(7311);' + readFileSync(new URL('schema.sql', import.meta.url), 'utf8'))
  } finally { await client.end() }
}

// Never pass a payload, a key or a response body to this.
export const log = (message: string) => console.log(new Date().toISOString() + ' ' + message)
