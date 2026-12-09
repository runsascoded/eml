export interface DateOptions {
  /** Reference time for relative dates (default: now). */
  now?: Date
  locale?: string
  timeZone?: string
}

const DAY = 24 * 60 * 60 * 1000

/** Calendar-day difference between two instants in `timeZone` (positive when `then` is earlier). */
function daysBetween(then: Date, now: Date, timeZone?: string): number {
  const day = (d: Date) => {
    const [y, m, dd] = new Intl.DateTimeFormat('en-CA', { timeZone, year: 'numeric', month: '2-digit', day: '2-digit' }).format(d).split('-').map(Number)
    return Date.UTC(y, m - 1, dd)
  }
  return Math.round((day(now) - day(then)) / DAY)
}

/**
 * Compact date for a message list: the time today, "Yesterday", the weekday within a week, else month and day (with
 * the year when it isn't this year's; archives span many).
 */
export function formatShortDate(iso: string, { now = new Date(), locale, timeZone }: DateOptions = {}): string {
  const date = new Date(iso)
  const days = daysBetween(date, now, timeZone)
  if (days === 0) return date.toLocaleTimeString(locale, { timeZone, hour: 'numeric', minute: '2-digit' })
  if (days === 1) return 'Yesterday'
  if (days > 1 && days < 7) return date.toLocaleDateString(locale, { timeZone, weekday: 'short' })
  const year = (d: Date) => d.toLocaleDateString('en-US', { timeZone, year: 'numeric' })
  const sameYear = year(date) === year(now)
  return date.toLocaleDateString(locale, { timeZone, month: 'short', day: 'numeric', ...(sameYear ? {} : { year: 'numeric' }) })
}

/** Full date and time, e.g. for a message's header. */
export function formatFullDate(iso: string, { locale, timeZone }: Omit<DateOptions, 'now'> = {}): string {
  return new Date(iso).toLocaleString(locale, { timeZone, dateStyle: 'medium', timeStyle: 'short' })
}
