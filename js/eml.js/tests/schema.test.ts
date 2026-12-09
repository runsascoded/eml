import { readFileSync, readdirSync } from 'node:fs'
import { resolve } from 'node:path'
import Ajv2020 from 'ajv/dist/2020'
import addFormats from 'ajv-formats'
import { expect, test } from 'vitest'
import type { Thread } from '../src'

const ROOT = `${resolve(import.meta.dirname, '../../..')}/`
const read = (path: string) => JSON.parse(readFileSync(`${ROOT}${path}`, 'utf8'))

const ajv = new Ajv2020({ allErrors: true })
addFormats(ajv)
const validate = ajv.compile<Thread>(read('schema/thread.schema.json'))
const errors = () => (validate.errors ?? []).map(e => [e.instancePath, e.message])

const FIXTURES = readdirSync(`${ROOT}fixtures/threads`).filter(f => f.endsWith('.json')).sort()

test('fixtures are present', () => {
  expect(FIXTURES.length).toBeGreaterThan(0)
})

test.each(FIXTURES)('%s matches the schema', name => {
  const thread: Thread = read(`fixtures/threads/${name}`)
  validate(thread)
  expect(errors()).toEqual([])
})

test('a message without a sender is rejected', () => {
  const thread = read('fixtures/threads/forward-then-reply.json')
  delete thread.messages[0].from
  validate(thread)
  expect(errors()).toEqual([['/messages/0', "must have required property 'from'"]])
})

test('a non-ISO date is rejected', () => {
  const thread = read('fixtures/threads/forward-then-reply.json')
  thread.messages[1].sentAt = 'yesterday'
  validate(thread)
  expect(errors()).toEqual([['/messages/1/sentAt', 'must match format "date-time"']])
})
