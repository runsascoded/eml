import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from 'vitest'
import { ownText, previewText, splitQuoted } from '../src'

interface PreviewCase { name: string; text: string; preview: string; own?: string }
const CASES: PreviewCase[] = JSON.parse(readFileSync(resolve(import.meta.dirname, '../../../fixtures/text/preview.json'), 'utf8'))

test.each(CASES.map(c => [c.name, c] as const))('preview: %s', (_, c) => {
  expect(previewText(c.text)).toBe(c.preview)
  if (c.own !== undefined) expect(ownText(c.text)).toBe(c.own)
})

test('splitQuoted: a wrapped Gmail attribution starts the history', () => {
  expect(splitQuoted('Thanks!\n\nOn Fri, Sep 26, 2025 at 5:13 PM, Pat <p@x.invalid>\nwrote:\n> hi')).toEqual({
    own: 'Thanks!\n',
    quoted: 'On Fri, Sep 26, 2025 at 5:13 PM, Pat <p@x.invalid>\nwrote:\n> hi',
  })
})

test("splitQuoted: a forward's header isn't mistaken for an Outlook reply header", () => {
  const text = 'FYI\n\n---------- Forwarded message ---------\nFrom: Kim <k@x.invalid>\nDate: Wed, Sep 17, 2025\nSubject: 608\nTo: Ryan\n\nPlease see the proposal.'
  expect(splitQuoted(text)).toEqual({ own: text, quoted: null })
})

test("splitQuoted: a forwarded message's own reply history folds", () => {
  expect(splitQuoted('FYI\n---------- Forwarded message ---------\nFrom: Kim <k@x.invalid>\nDate: Wed\n\nSee below.\n\nOn Tue, Sep 16, 2025, Pat <p@x.invalid> wrote:\n> earlier')).toEqual({
    own: 'FYI\n---------- Forwarded message ---------\nFrom: Kim <k@x.invalid>\nDate: Wed\n\nSee below.\n',
    quoted: 'On Tue, Sep 16, 2025, Pat <p@x.invalid> wrote:\n> earlier',
  })
})

test('splitQuoted: an Outlook From/Sent header starts the history', () => {
  expect(splitQuoted('Will do.\n\nFrom: Pat\nSent: Monday\nTo: Sam\nPlease fix')).toEqual({
    own: 'Will do.\n',
    quoted: 'From: Pat\nSent: Monday\nTo: Sam\nPlease fix',
  })
})

test("splitQuoted: a message that's all history, or none, isn't split", () => {
  expect(splitQuoted('> hi\n> there')).toEqual({ own: '> hi\n> there', quoted: null })
  expect(splitQuoted('Hello')).toEqual({ own: 'Hello', quoted: null })
})
