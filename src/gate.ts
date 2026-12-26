/**
 * At most `total` at a time and `each` for one app; the first in line whose app has room goes next.
 * Gives null when it took longer than `waitMs`, or at once when `line` of this app are waiting already.
 * Otherwise call what it gives when done; calling it again does nothing.
 */
export function gate(total: number, each: number, waitMs: number, line = Infinity) {
  type Waiter = { app: number; go: (release: (() => void) | null) => void }
  const held = new Map<number, number>()
  const waiting: Waiter[] = []
  let free = total

  function next() {
    while (free > 0) {
      const i = waiting.findIndex((w) => (held.get(w.app) ?? 0) < each)
      if (i < 0) return
      const [{ app, go }] = waiting.splice(i, 1)
      free--
      held.set(app, (held.get(app) ?? 0) + 1)
      let mine = true
      go(() => {
        if (!mine) return
        mine = false
        free++
        const left = held.get(app)! - 1
        if (left) held.set(app, left); else held.delete(app)
        next()
      })
    }
  }

  return (app: number) => new Promise<(() => void) | null>((resolve) => {
    if (waiting.filter((w) => w.app === app).length >= line) return resolve(null)
    const w: Waiter = { app, go: (release) => { clearTimeout(timer); resolve(release) } }
    const timer = setTimeout(() => { waiting.splice(waiting.indexOf(w), 1); resolve(null) }, waitMs)
    waiting.push(w)
    next()
  })
}
