import { expect, test } from 'vitest'
import { formatFullDate, formatShortDate } from '../src'

const now = new Date('2026-12-01T20:00:00Z')
/** ICU versions differ on the space before AM/PM (U+0020, or U+202F narrow no-break space). */
const spaces = (s: string) => s.replace(/\s/gu, ' ')
const short = (iso: string, timeZone = 'UTC') => spaces(formatShortDate(iso, { now, locale: 'en-US', timeZone }))

test('formatShortDate: time today, Yesterday, weekday this week, then month/day (+ year when not this year)', () => {
  expect([
    short('2026-12-01T15:04:00Z'),
    short('2026-11-30T15:00:00Z'),
    short('2026-11-28T15:00:00Z'),
    short('2026-09-10T22:15:00Z'),
    short('2019-07-04T12:00:00Z'),
  ]).toEqual(['3:04 PM', 'Yesterday', 'Sat', 'Sep 10', 'Jul 4, 2019'])
})

test('formatShortDate: days are counted in the given time zone', () => {
  expect([short('2026-12-01T03:00:00Z'), short('2026-12-01T03:00:00Z', 'America/New_York')]).toEqual(['3:00 AM', 'Yesterday'])
})

test('formatFullDate', () => {
  expect(spaces(formatFullDate('2026-09-10T22:15:00Z', { locale: 'en-US', timeZone: 'UTC' }))).toBe('Sep 10, 2026, 10:15 PM')
})
