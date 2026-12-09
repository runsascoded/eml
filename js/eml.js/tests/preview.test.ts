import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from 'vitest'
import { bodyPreview, messagePreview, type Thread } from '../src'

const FIXTURES = resolve(import.meta.dirname, '../../../fixtures')
interface Case { name: string; html: string | null; text?: string; preview: string }
const CASES: Case[] = JSON.parse(readFileSync(`${FIXTURES}/text/body-preview.json`, 'utf8'))

test.each(CASES.map(c => [c.name, c] as const))('bodyPreview: %s', (_, c) => {
  expect(bodyPreview({ html: c.html, text: c.text ?? null })).toBe(c.preview)
})

test("messagePreview: the server's snippet, else the inline body, else nothing", () => {
  const thread: Thread = JSON.parse(readFileSync(`${FIXTURES}/threads/forward-then-reply.json`, 'utf8'))
  const [forward, reply] = thread.messages
  expect([messagePreview(forward), messagePreview(reply), messagePreview({ ...reply, snippet: undefined })]).toEqual([
    'FYI, see below',
    'Thanks, a plumber is scheduled for Friday.',
    '',
  ])
})
