const num = (name: string, fallback: number) => {
  const n = Number(process.env[name] || fallback)
  if (!(n > 0 || (n === 0 && name === 'PORT'))) throw new Error(name + ' must be a number above 0') // port 0: any free one
  return n
}
const must = (name: string, min: number, hint: string) => {
  const v = process.env[name] ?? ''
  if (v.length < min) { console.error(`${name} is missing or too short: ${hint}`); process.exit(1) }
  return v
}

export const readConfig = () => ({
  databaseUrl: must('DATABASE_URL', 1, 'the Postgres address'),
  statusPassword: must('STATUS_PASSWORD', 16, 'the status page needs a password of at least 16 characters'),
  port: num('PORT', 8080),
  slots: num('SLOTS', 100),
  leaseS: num('LEASE_S', 30),
  backoffS: num('BACKOFF_S', 10),
  bodyS: num('BODY_S', 30),
  sendS: num('SEND_S', 20),
  graceS: num('SHUTDOWN_GRACE_S', 20),
})
