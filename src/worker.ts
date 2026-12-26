import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { log, type Db } from './db.ts'
import { deliver } from './deliver.ts'
import { gate } from './gate.ts'
import { claim, cleanup, finish, giveBack, loadPayload, reap, renew, type Claimed } from './jobs.ts'
import { runSchedules } from './schedules.ts'

const POLL_MS = 500
const ABORTED = Symbol(), NOT_LOADED = Symbol()
const BIG_AT_ONCE = 8, BIG_PER_APP = 4, BIG_WAIT_MS = 5000

type Running = { job: Claimed; abort: AbortController; leaseEnd: number; lost: boolean }

export function startWorker(db: Db, o: { slots: number; leaseS: number; backoffS: number; sendS: number; graceS: number }) {
  const name = randomUUID()
  const running = new Map<string, Running>() // by id:attempt, which names one lease
  const bigJob = gate(BIG_AT_ONCE, BIG_PER_APP, BIG_WAIT_MS)
  const now = () => performance.now() // a clock that never jumps
  let stopping = false, pumping: Promise<void> | null = null, again = false, lastClaim = Date.now()

  // Whatever goes wrong with the database while a result is written, try for a while: the work is done,
  // and a result that is lost means the job runs once more.
  async function write<T>(what: () => Promise<T>): Promise<T | undefined> {
    for (let i = 0; i < 6; i++) {
      try { return await what() } catch (e: any) { log('could not write a result: ' + e.message) }
      await sleep(1000)
    }
  }

  async function run(r: Running) {
    const { job } = r
    const over = () => { running.delete(`${job.id}:${job.attempt}`); wake() }
    let sent = () => {}
    if (job.payload === null) {
      const release = await bigJob(job.app_id)
      if (!release) { // others are slow to take theirs: free the slot and try again later
        if (!r.lost) await write(() => giveBack(db, [job], { error: 'waited too long for its turn to be sent, trying again', unsent: true, delayS: 2, backoffS: o.backoffS }))
        return over()
      }
      sent = release
      try { job.payload = await loadPayload(db, job) } catch (e: any) { r.abort.abort(NOT_LOADED); log('could not load a payload: ' + e.message) }
      const slow = setTimeout(() => r.abort.abort(`the app did not take the whole request within ${o.sendS} s`), o.sendS * 1000)
      sent = () => { clearTimeout(slow); release() }
    }
    const timer = setTimeout(() => r.abort.abort(`timeout: no answer within ${job.timeout_s} s`), job.timeout_s * 1000)
    const result = await deliver(job, r.abort.signal, sent)
    sent()
    clearTimeout(timer)
    if (result.ok) await write(() => finish(db, job))
    else if (!r.lost) {
      const why = r.abort.signal.reason
      const [back] = await write(() => giveBack(db, [job], why === ABORTED || why === NOT_LOADED
        ? { error: why === ABORTED ? 'the service was stopped before the job was finished' : 'the payload could not be read', free: true, delayS: why === ABORTED ? 0 : 1, backoffS: o.backoffS }
        : { error: result.error, free: result.retryAfterS !== undefined, delayS: result.retryAfterS, backoffS: o.backoffS })) ?? []
      if (back?.state === 'dead') log(`job ${job.id} in ${back.queue} is dead after ${job.attempt} deliveries`)
    }
    over()
  }

  async function pump() {
    do {
      again = false
      const free = o.slots - running.size
      if (stopping || free <= 0) break
      const leaseEnd = now() + o.leaseS * 1000 // from before the query, so ours ends before the database's
      // Half the slots at most for one app, over all its queues: a slow app cannot take the whole process.
      // ponytail: two slow apps together still can. A smaller share, or more copies, if that ever happens.
      const mine: Record<number, number> = {}
      for (const { job } of running.values()) mine[job.app_id] = (mine[job.app_id] ?? 0) + 1
      const jobs = await claim(db, name, free, Math.ceil(o.slots / 2), mine, o.leaseS)
      lastClaim = Date.now()
      for (const job of jobs) {
        const r: Running = { job, abort: new AbortController(), leaseEnd, lost: false }
        running.set(`${job.id}:${job.attempt}`, r)
        void run(r)
      }
      if (jobs.length) again = true
    } while (again)
  }
  function wake() {
    if (pumping) { again = true; return }
    pumping = pump().catch((e) => log('claim failed: ' + e.message)).finally(() => { pumping = null })
  }

  async function renewAll() {
    const mine = [...running.values()].filter((r) => !r.lost)
    if (!mine.length) return
    const leaseEnd = now() + o.leaseS * 1000
    // By id and attempt, never by worker name: a claim whose answer got lost must run out, not live for ever.
    const kept = new Set((await renew(db, mine.map((r) => r.job), o.leaseS)).map((l) => `${l.id}:${l.attempt}`))
    for (const r of mine) if (kept.has(`${r.job.id}:${r.job.attempt}`)) r.leaseEnd = leaseEnd
  }

  // When the database cannot be reached, leases run out while the requests go on. End them before
  // another copy starts the same jobs.
  async function dropLost() {
    for (const r of running.values()) {
      if (r.lost || now() < r.leaseEnd - Math.min(2000, o.leaseS * 100)) continue
      r.lost = true
      r.abort.abort('the lease ran out')
    }
  }

  const timers: NodeJS.Timeout[] = []
  function every(ms: number, what: string, job: () => unknown) {
    let busy = false
    timers.push(setInterval(async () => {
      if (busy) return
      busy = true
      try { await job() } catch (e: any) { log(`${what} failed: ${e.message}`) } finally { busy = false }
    }, ms))
  }
  every(POLL_MS, 'claim', wake)
  every(o.leaseS * 1000 / 3, 'renewing leases', renewAll)
  every(Math.min(1000, o.leaseS * 100), 'lease check', dropLost)
  every(Math.min(5000, o.leaseS * 500), 'taking back leases', async () => {
    const back = await reap(db, o.backoffS)
    if (back.length) { log(`took back ${back.length} jobs whose worker is gone`); wake() }
  })
  every(1000, 'schedules', async () => { if (!stopping && await runSchedules(db)) wake() })
  every(60_000, 'cleanup', () => cleanup(db))
  wake()

  return {
    wake,
    running: () => running.size,
    healthy: () => Date.now() - lastClaim < 30_000 || running.size >= o.slots,
    /** No new jobs; what runs gets graceS to finish, the rest goes back in line. */
    async stop() {
      stopping = true
      await pumping
      for (const end = now() + o.graceS * 1000; running.size && now() < end;) await sleep(50)
      for (const r of running.values()) r.abort.abort(ABORTED)
      for (const end = now() + 5000; running.size && now() < end;) await sleep(50)
      timers.forEach(clearInterval)
    },
  }
}
