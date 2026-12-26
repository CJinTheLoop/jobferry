// Cron with five numeric fields: minute hour day-of-month month day-of-week.
//
// Clock changes: a time that is skipped in spring runs as much later as the clock jumped (02:30 runs at
// 03:30), and a time that comes twice in autumn runs once, the first time. When the hour field starts
// with * the schedule goes by the hour instead: it runs in both hours that come twice, and has nothing
// to make up for in the hour that is skipped.

const FIELDS = [['minute', 0, 59], ['hour', 0, 23], ['day', 1, 31], ['month', 1, 12], ['weekday', 0, 7]] as const
const DAY = 86_400_000

function parseField(text: string, [name, min, max]: (typeof FIELDS)[number]): Set<number> {
  const out = new Set<number>()
  for (const part of text.split(',')) {
    const m = /^(?:\*|(\d{1,2})(?:-(\d{1,2}))?)(?:\/(\d{1,2}))?$/.exec(part)
    if (!m) throw new Error(`cron: cannot read "${part}" in the ${name} field`)
    const from = m[1] ? +m[1] : min
    const to = m[2] ? +m[2] : m[1] && !m[3] ? from : max
    const step = m[3] ? +m[3] : 1
    if (from < min || to > max || from > to || step < 1) throw new Error(`cron: "${part}" is outside ${min}-${max} in the ${name} field`)
    for (let v = from; v <= to; v += step) out.add(v)
  }
  return out
}

/** The first run after `after`. Throws when the cron or the time zone is wrong, or it never runs. */
export function nextRun(cron: string, timezone: string, after: Date): Date {
  const parts = cron.trim().split(/\s+/)
  if (parts.length !== 5) throw new Error('cron: five fields are needed (minute hour day month weekday)')
  const [minutes, hours, days, months, weekdays] = parts.map((p, i) => parseField(p, FIELDS[i]))
  if (weekdays.has(7)) weekdays.add(0)
  const byTheHour = parts[1].startsWith('*')
  // Standard cron: when both day fields are limited, either one is enough.
  const either = !parts[2].startsWith('*') && !parts[4].startsWith('*')

  // "Wall" times are what a clock on the wall shows, kept as if they were UTC.
  const clock = new Intl.DateTimeFormat('en-US', {
    timeZone: timezone, hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric',
  })
  const offset = (utc: number) => {
    const p = Object.fromEntries(clock.formatToParts(utc).map((x) => [x.type, +x.value]))
    return Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second) - Math.floor(utc / 1000) * 1000
  }

  const start = after.getTime()
  const firstDay = Math.floor((start + offset(start)) / DAY) * DAY
  // From the day before (a clock change can move a run past midnight) to eight years on (29 February).
  for (let day = firstDay - DAY; day < firstDay + 2930 * DAY; day += DAY) {
    const d = new Date(day)
    const dom = days.has(d.getUTCDate()), dow = weekdays.has(d.getUTCDay())
    if (!months.has(d.getUTCMonth() + 1) || !(either ? dom || dow : dom && dow)) continue
    const before = offset(day - DAY), later = offset(day + 2 * DAY)
    let best = Infinity
    for (const h of hours) for (const m of minutes) {
      const wall = day + h * 3_600_000 + m * 60_000
      let runs = [wall - before]
      if (before !== later) {
        const real = [wall - before, wall - later].filter((t) => t + offset(t) === wall).sort((a, b) => a - b)
        if (byTheHour) runs = real
        else if (real.length) runs = [real[0]]
      }
      for (const t of runs) if (t > start && t < best) best = t
    }
    // The next day cannot hold an earlier run than this one, except across a clock change of a whole day.
    if (best < Infinity) return new Date(best)
  }
  throw new Error('cron: this never runs')
}
