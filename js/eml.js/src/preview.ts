import { isForward } from './fold'
import { previewText } from './text'
import { hasBody, type Body, type Message } from './types'

const BLOCKS = 'address, blockquote, div, dl, dt, dd, h1, h2, h3, h4, h5, h6, hr, li, ol, p, pre, section, table, tr, ul'

/**
 * HTML → text, one line per block or `<br>`, without styles, scripts or Gmail signatures; with `dropQuotes`, also
 * without quoted history (forwards stay). Parsed inertly: `DOMParser` runs no scripts and loads no resources.
 */
function htmlText(html: string, dropQuotes: boolean): string {
  const doc = new DOMParser().parseFromString(html, 'text/html')
  doc.querySelectorAll('style, script, head, title, .gmail_signature').forEach(el => el.remove())
  if (dropQuotes) doc.querySelectorAll(".gmail_quote, blockquote[type='cite'], [id*='yahoo_quoted']").forEach(el => { if (!isForward(el)) el.remove() })
  doc.querySelectorAll('br').forEach(br => br.replaceWith('\n'))
  doc.querySelectorAll(BLOCKS).forEach(el => { el.before('\n'); el.after('\n') })
  return doc.body?.textContent ?? ''
}

/**
 * A body's own words on one line: quoted history and signatures dropped, forwards kept (a bare forward previews the
 * forwarded text), then cut by `previewText`'s rules for history that isn't marked up. A message that is all history
 * keeps its full text. Python's `eml.preview.body_preview` is the twin (`fixtures/text/body-preview.json`).
 */
export function bodyPreview(body: Pick<Body, 'html' | 'text'>, max = 200): string {
  if (!body.html) return previewText(body.text ?? '', max)
  return previewText(htmlText(body.html, true), max) || previewText(htmlText(body.html, false), max)
}

/** A message's preview: the server's `snippet` if any, else computed from an inline body ('' when neither). */
export function messagePreview(message: Message, max = 200): string {
  if (message.snippet !== undefined) return message.snippet.slice(0, max)
  return hasBody(message) ? bodyPreview({ html: message.html ?? null, text: message.text ?? null }, max) : ''
}
