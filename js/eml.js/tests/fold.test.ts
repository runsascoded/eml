import { expect, test } from 'vitest'
import { DARK_CSS, PAPER_CSS, foldQuotes, renderBody, sanitize, type RenderOptions, type SafeHtml } from '../src'

const SUMMARY = '<summary>• • •  quoted text</summary>'

/** Fold `html` (sanitized first, as hosts do) in a fresh element; return its markup and the fold count. */
function folded(html: string): [string, number] {
  const el = document.createElement('div')
  el.innerHTML = sanitize(html).html
  const n = foldQuotes(el)
  return [el.innerHTML, n]
}

test('a Gmail reply folds its quote', () => {
  const quote = '<div class="gmail_quote"><div class="gmail_attr">On Mon, Sep 1, 2025 at 9:00 AM Pat &lt;p@x.invalid&gt; wrote:<br></div><blockquote class="gmail_quote">hi</blockquote></div>'
  expect(folded(`<div>Thanks!</div>${quote}`)).toEqual([`<div>Thanks!</div><details class="fold">${SUMMARY}${quote}</details>`, 1])
})

test('a Gmail forward stays open', () => {
  const html = '<div>FYI</div><div class="gmail_quote"><div class="gmail_attr">---------- Forwarded message ---------<br>From: Kim &lt;k@x.invalid&gt;<br></div><div>Proposal attached.</div></div>'
  expect(folded(html)).toEqual([html, 0])
})

test("a forward's own quoted history still folds", () => {
  const inner = '<blockquote type="cite">earlier</blockquote>'
  const html = `<div class="gmail_quote">---------- Forwarded message ---------<br>From: Kim<br><div>See below.</div><div>On Tue, Sep 16, 2025, Pat wrote:</div>${inner}</div>`
  expect(folded(html)).toEqual([html.replace(inner, `<details class="fold">${SUMMARY}${inner}</details>`), 1])
})

test("Outlook's divider folds with the history after it", () => {
  const history = '<div id="user-content-divRplyFwdMsg"><b>From:</b> Pat<br><b>Sent:</b> Monday<br><b>Subject:</b> RE: Leak</div><div>Please fix</div>'
  expect(folded('<p>Will do.</p><div id="divRplyFwdMsg"><b>From:</b> Pat<br><b>Sent:</b> Monday<br><b>Subject:</b> RE: Leak</div><div>Please fix</div>')).toEqual([
    `<p>Will do.</p><details class="fold">${SUMMARY}${history}</details>`,
    1,
  ])
})

test('an Outlook forward (Subject: FW:) stays open', () => {
  expect(folded('<p>FYI</p><div id="divRplyFwdMsg"><b>From:</b> Pat<br><b>Subject:</b> FW: Leak</div><div>Body</div>')).toEqual([
    '<p>FYI</p><div id="user-content-divRplyFwdMsg"><b>From:</b> Pat<br><b>Subject:</b> FW: Leak</div><div>Body</div>',
    0,
  ])
})

test('without quote markup, an "On … wrote:" line and what follows fold', () => {
  expect(folded('<div>Sure.</div><div>On Mon, Sep 1, 2025, Pat wrote:</div><div>earlier</div>')).toEqual([
    `<div>Sure.</div><details class="fold">${SUMMARY}<div>On Mon, Sep 1, 2025, Pat wrote:</div><div>earlier</div></details>`,
    1,
  ])
})

const styles = (root: ShadowRoot) => root.querySelector('style')!.textContent!

test('renderBody: HTML renders in a shadow root, folded; re-rendering replaces it', () => {
  const host = document.createElement('div')
  const root = renderBody(host, { html: sanitize('<p>Hi</p><blockquote type="cite">old</blockquote>').html, text: null })
  expect(root.querySelector('.body')!.innerHTML).toBe(`<p>Hi</p><details class="fold">${SUMMARY}<blockquote type="cite">old</blockquote></details>`)
  expect(renderBody(host, { html: '<p>Bye</p>' as SafeHtml, text: null })).toBe(root)
  expect(root.querySelector('.body')!.innerHTML).toBe('<p>Bye</p>')
})

test('renderBody: plain text is text (never markup), with its reply history folded', () => {
  const root = renderBody(document.createElement('div'), { html: null, text: '<b>Sure</b>\n\nOn Mon, Sep 1, 2025, Pat wrote:\n> hi' })
  expect([...root.children].slice(1).map(el => el.outerHTML)).toEqual([
    '<pre class="text">&lt;b&gt;Sure&lt;/b&gt;\n</pre>',
    `<details class="fold">${SUMMARY}<pre class="text">On Mon, Sep 1, 2025, Pat wrote:\n&gt; hi</pre></details>`,
  ])
})

test('renderBody: a message with no body says so', () => {
  const root = renderBody(document.createElement('div'), { html: null, text: null })
  expect(root.querySelector('p.empty')!.textContent).toBe('(no content)')
})

test('renderBody: paper by default; adaptive overrides sender colors only when dark', () => {
  const content = { html: '<p>x</p>' as SafeHtml, text: null }
  const css = (options?: RenderOptions) => styles(renderBody(document.createElement('div'), content, options))
  expect([css(), css({ theme: 'adaptive', dark: false }), css({ theme: 'adaptive', dark: true })]).toEqual([
    PAPER_CSS,
    PAPER_CSS,
    PAPER_CSS + DARK_CSS,
  ])
})
