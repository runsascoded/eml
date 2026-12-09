import { readFileSync, readdirSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test } from 'vitest'
import { parseEml } from '../src/parse'

const DIR = resolve(import.meta.dirname, '../../../fixtures/eml')
const CASES = readdirSync(DIR).filter(f => f.endsWith('.eml')).map(f => f.replace(/\.eml$/, '')).sort()

test.each(CASES)('%s matches its fixture (as Python parses it)', async name => {
  const message = await parseEml(readFileSync(`${DIR}/${name}.eml`), { id: name })
  expect(message).toEqual(JSON.parse(readFileSync(`${DIR}/${name}.json`, 'utf8')))
})

test('missing dates use the fallback', async () => {
  const raw = 'From: a@example.invalid\n\nHi\n'
  expect([
    (await parseEml(raw, { id: 'x' })).sentAt,
    (await parseEml(raw, { id: 'x', fallbackDate: '2020-01-02T03:04:05Z' })).sentAt,
  ]).toEqual(['1970-01-01T00:00:00Z', '2020-01-02T03:04:05Z'])
})
