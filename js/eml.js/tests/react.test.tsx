import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import type { Body, Message, Thread as ThreadT, ThreadPage } from '../src'
import { Thread, ThreadList } from '../src/react'

const read = <T,>(path: string): T => JSON.parse(readFileSync(resolve(import.meta.dirname, '../../../fixtures', path), 'utf8'))
const THREAD = read<ThreadT>('threads/forward-then-reply.json')
const PAGE = read<ThreadPage>('thread-pages/first-page.json')
const dateOptions = { locale: 'en-US', timeZone: 'UTC' }
const REPLY = 'Thanks, a plumber is scheduled for Friday.'

const writeText = vi.fn((_: string) => Promise.resolve())
beforeEach(() => {
  writeText.mockClear()
  Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
})
afterEach(cleanup)

const articles = () => screen.getAllByRole('article')
const header = (article: HTMLElement) => article.querySelector<HTMLElement>('.eml-message-header')!
/** Per message: [sender, open, collapsed preview]. */
const summary = () => articles().map(a => [
  a.querySelector('.eml-sender')!.textContent,
  a.hasAttribute('data-open'),
  a.querySelector('.eml-snippet')?.textContent ?? null,
])
/** A rendered body's text (its shadow root, minus the stylesheet). */
const bodyText = (article: HTMLElement) => article.querySelector('.eml-body-content')?.shadowRoot?.querySelector('.body, pre.text')?.textContent ?? null

function loader(bodies: Record<string, Body>) {
  const calls: string[] = []
  const loadBody = (m: Message) => {
    calls.push(m.id)
    return Promise.resolve(bodies[m.id])
  }
  return { calls, loadBody }
}

test('the latest message opens by default, and its omitted body loads once', async () => {
  const { calls, loadBody } = loader({ m2: { html: null, text: REPLY } })
  render(<Thread thread={THREAD} loadBody={loadBody} dateOptions={dateOptions} />)
  expect(screen.getByRole('heading').textContent).toBe('Fwd: Leak into #608')
  expect(summary()).toEqual([['Pat Board', false, 'FYI, see below'], ['Sam Manager', true, null]])
  await waitFor(() => expect(bodyText(articles()[1])).toBe(REPLY))
  expect(calls).toEqual(['m2'])
})

test('inline bodies render without loading; a forward stays open; reopening reuses the loaded body', async () => {
  const { calls, loadBody } = loader({ m2: { html: null, text: REPLY } })
  render(<Thread thread={THREAD} loadBody={loadBody} />)
  await waitFor(() => expect(calls).toEqual(['m2']))
  fireEvent.click(header(articles()[0]))
  const m1 = articles()[0]
  expect([bodyText(m1), m1.querySelector('.eml-body-content')!.shadowRoot!.querySelectorAll('details.fold').length]).toEqual([
    'FYI, see below---------- Forwarded message ---------From: Pat Board <pat@example.invalid>Subject: Leak into #608I found water damage in my ceiling today.',
    0,
  ])
  fireEvent.click(header(articles()[1]))
  fireEvent.click(header(articles()[1]))
  await waitFor(() => expect(bodyText(articles()[1])).toBe(REPLY))
  expect([calls, summary()]).toEqual([['m2'], [['Pat Board', true, null], ['Sam Manager', true, null]]])
})

test('a failed load shows its error, and is retried on reopening', async () => {
  let fail = true
  const loadBody = vi.fn(async (): Promise<Body> => {
    if (fail) throw new Error('offline')
    return { html: null, text: REPLY }
  })
  render(<Thread thread={THREAD} loadBody={loadBody} />)
  expect((await screen.findByRole('alert')).textContent).toBe('offline')
  fail = false
  fireEvent.click(header(articles()[1]))
  fireEvent.click(header(articles()[1]))
  await waitFor(() => expect(bodyText(articles()[1])).toBe(REPLY))
  expect(loadBody.mock.calls.length).toBe(2)
})

test('controlled: toggles made before the host re-renders all apply', () => {
  const changes: string[][] = []
  render(<Thread thread={THREAD} expanded={new Set()} onExpandedChange={s => changes.push([...s].sort())} loadBody={loader({}).loadBody} />)
  act(() => {
    fireEvent.click(header(articles()[0]))
    fireEvent.click(header(articles()[1]))
  })
  expect([changes, summary().map(s => s[1])]).toEqual([[['m1'], ['m1', 'm2']], [false, false]])
})

test('Expand all / Collapse all', () => {
  render(<Thread thread={THREAD} loadBody={loader({ m2: { html: null, text: REPLY } }).loadBody} />)
  fireEvent.click(screen.getByRole('button', { name: 'Collapse all' }))
  const closed = summary().map(s => s[1])
  fireEvent.click(screen.getByRole('button', { name: 'Expand all' }))
  expect([closed, summary().map(s => s[1])]).toEqual([[false, false], [true, true]])
})

test('a linked message opens and scrolls into view', () => {
  const scrolled: string[] = []
  const original = Element.prototype.scrollIntoView
  Element.prototype.scrollIntoView = function () { scrolled.push(this.id) }
  try {
    render(<Thread thread={THREAD} linkedId="m1" loadBody={loader({ m2: { html: null, text: REPLY } }).loadBody} />)
    expect([summary().map(s => s[1]), scrolled]).toEqual([[true, true], ['m-m1']])
  } finally {
    Element.prototype.scrollIntoView = original
  }
})

test('an open message: recipients, copy link, host actions, attachments', async () => {
  render(
    <Thread
      thread={THREAD}
      linkedId="m1"
      loadBody={loader({ m2: { html: null, text: REPLY } }).loadBody}
      messageHref={m => `/mail/m/${m.id}`}
      attachmentHref={(m, a) => `/att/${m.id}/${a.name}`}
      actions={m => <button type="button">Reply to {m.id}</button>}
    />,
  )
  const m1 = articles()[0]
  const rows = () => [...m1.querySelectorAll('.eml-addresses')].map(r => r.textContent)
  const names = rows()
  fireEvent.click(m1.querySelector('.eml-meta-addresses')!)
  expect([names, rows()]).toEqual([
    ['FromPat Board', 'Toboard@example.invalid'],
    ['FromPat Board <pat@example.invalid>', 'Toboard@example.invalid'],
  ])
  fireEvent.click(within(m1).getByRole('button', { name: 'Copy link' }))
  await within(m1).findByRole('button', { name: 'Link copied' })
  expect(writeText.mock.calls).toEqual([[new URL('/mail/m/m1', location.href).href]])
  expect(within(m1).getByRole('button', { name: 'Reply to m1' }).tagName).toBe('BUTTON')
  expect([...m1.querySelectorAll('.eml-attachment')].map(a => [a.getAttribute('href'), a.querySelector('img')?.getAttribute('src'), a.textContent])).toEqual([
    ['/att/m1/ceiling.jpg', '/att/m1/ceiling.jpg', 'ceiling.jpg177.8 KB'],
  ])
})

test("an address chip's tooltip shows the full address and copies it", async () => {
  render(<Thread thread={THREAD} linkedId="m1" loadBody={loader({ m2: { html: null, text: REPLY } }).loadBody} />)
  const m1 = articles()[0]
  fireEvent.focus(m1.querySelector('.eml-address')!)
  const tip = await screen.findByRole('tooltip')
  expect(tip.textContent).toBe('Pat Board<pat@example.invalid>⧉')
  fireEvent.click(within(tip).getByRole('button', { name: 'Copy pat@example.invalid' }))
  await waitFor(() => expect(writeText.mock.calls).toEqual([['pat@example.invalid']]))
})

test("inline (cid:) images show in the body via the host's attachment URLs, and aren't listed as attachments", async () => {
  const loadBody = async (): Promise<Body> => ({
    html: '<p>Invoice attached.</p><img src="cid:logo123" alt="Logo">',
    text: null,
    attachments: [
      { name: 'logo.png', contentType: 'image/png', contentId: 'logo123', inline: true },
      { name: 'Invoice 1.pdf', size: 13, contentType: 'application/pdf' },
    ],
  })
  render(<Thread thread={THREAD} loadBody={loadBody} attachmentHref={(m, a) => `/att/${m.id}/${a.name}`} />)
  const m2 = articles()[1]
  await waitFor(() => expect(bodyText(m2)).toBe('Invoice attached.'))
  expect([
    m2.querySelector('.eml-body-content')!.shadowRoot!.querySelector('img')!.getAttribute('src'),
    [...m2.querySelectorAll('.eml-attachment')].map(a => a.getAttribute('href')),
  ]).toEqual(['/att/m2/logo.png', ['/att/m2/Invoice 1.pdf']])
})

test('remote images wait for the reader', () => {
  const thread: ThreadT = {
    ...THREAD,
    messages: [{ ...THREAD.messages[0], html: '<p>Hi</p><img src="https://t.example/p.gif" alt="logo">', attachments: [] }],
  }
  render(<Thread thread={thread} />)
  const img = () => articles()[0].querySelector('.eml-body-content')!.shadowRoot!.querySelector('img')!
  const before = img().getAttribute('src')
  fireEvent.click(screen.getByRole('button', { name: 'Load 1 remote image' }))
  expect([before, img().getAttribute('src'), screen.queryByRole('button', { name: /remote image/ })]).toEqual([null, 'https://t.example/p.gif', null])
})

test('ThreadList: who, subject, preview, date; plain clicks select, modified clicks follow the link', () => {
  const selected: string[] = []
  const more = vi.fn()
  render(
    <ThreadList
      threads={PAGE.threads}
      threadHref={t => `/t/${t.id}`}
      onSelect={t => selected.push(t.id)}
      selectedId="t2"
      hasMore
      onLoadMore={more}
      dateOptions={{ ...dateOptions, now: new Date('2026-12-01T20:00:00Z') }}
    />,
  )
  const rows = screen.getAllByRole('listitem')
  expect(rows.map(r => [
    r.querySelector('a')!.getAttribute('href'),
    r.querySelector('.eml-row-who')!.textContent,
    r.querySelector('.eml-row-subject')!.textContent,
    r.querySelector('.eml-row-snippet')?.textContent ?? null,
    r.querySelector('.eml-attachment-flag') !== null,
    r.querySelector('.eml-row-date')!.textContent,
    r.hasAttribute('data-selected'),
  ])).toEqual([
    ['/t/t1', 'Pat, Sam2', 'Fwd: Leak into #608', REPLY, true, 'Sep 11, 2025', false],
    ['/t/t2', 'noreply@example.invalid', '(no subject)', null, false, 'Jul 4, 2019', true],
  ])
  const link = rows[0].querySelector('a')!
  const followed = [fireEvent.click(link), fireEvent.click(link, { metaKey: true })]
  fireEvent.click(screen.getByRole('button', { name: 'Load more' }))
  expect([followed, selected, more.mock.calls.length]).toEqual([[false, true], ['t1'], 1])
})

test('ThreadList: empty and loading states', () => {
  const { rerender } = render(<ThreadList threads={[]} empty="No matches." />)
  const empty = screen.getByText('No matches.').tagName
  rerender(<ThreadList threads={[]} loading />)
  expect([empty, screen.getByRole('status').textContent, screen.queryByText('No matches.')]).toEqual(['P', 'Loading…', null])
})
