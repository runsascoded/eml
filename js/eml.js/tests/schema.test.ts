import { readFileSync, readdirSync } from 'node:fs'
import { resolve } from 'node:path'
import Ajv2020, { type ValidateFunction } from 'ajv/dist/2020'
import addFormats from 'ajv-formats'
import { expect, test } from 'vitest'
import type { Thread, ThreadPage } from '../src'

const ROOT = `${resolve(import.meta.dirname, '../../..')}/`
const read = (path: string) => JSON.parse(readFileSync(`${ROOT}${path}`, 'utf8'))

const SCHEMA = read('schema/thread.schema.json')
const ajv = new Ajv2020({ allErrors: true })
addFormats(ajv)
ajv.addSchema(SCHEMA)
const validateThread = ajv.getSchema<Thread>(SCHEMA.$id)!
const validatePage = ajv.compile<ThreadPage>({ $ref: `${SCHEMA.$id}#/$defs/ThreadPage` })
const errors = (validate: ValidateFunction) => (validate.errors ?? []).map(e => [e.instancePath, e.message])

const fixtures = (dir: string) => readdirSync(`${ROOT}fixtures/${dir}`).filter(f => f.endsWith('.json')).sort()
const THREADS = fixtures('threads')
const PAGES = fixtures('thread-pages')

test('fixtures are present', () => {
  expect([THREADS.length > 0, PAGES.length > 0]).toEqual([true, true])
})

test.each(THREADS)('threads/%s matches the schema', name => {
  validateThread(read(`fixtures/threads/${name}`))
  expect(errors(validateThread)).toEqual([])
})

test.each(PAGES)('thread-pages/%s matches the schema', name => {
  validatePage(read(`fixtures/thread-pages/${name}`))
  expect(errors(validatePage)).toEqual([])
})

test('a message without a sender is rejected', () => {
  const thread = read('fixtures/threads/forward-then-reply.json')
  delete thread.messages[0].from
  validateThread(thread)
  expect(errors(validateThread)).toEqual([['/messages/0', "must have required property 'from'"]])
})

test('a non-ISO date is rejected', () => {
  const thread = read('fixtures/threads/forward-then-reply.json')
  thread.messages[1].sentAt = 'yesterday'
  validateThread(thread)
  expect(errors(validateThread)).toEqual([['/messages/1/sentAt', 'must match format "date-time"']])
})
