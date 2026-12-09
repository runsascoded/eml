import { foldQuotes } from './fold'
import type { SafeHtml } from './sanitize'
import { splitQuoted } from './text'

/**
 * - `paper` (default): a light page whatever the host's theme. Senders hard-code dark text, so this keeps their colors.
 * - `adaptive`: follows the host's dark mode (`dark`), overriding the sender's colors when dark.
 */
export type Theme = 'paper' | 'adaptive'

export interface RenderOptions {
  theme?: Theme
  /** For `adaptive`: whether the host is dark. Defaults to the reader's `prefers-color-scheme`. */
  dark?: boolean
  /** The toggle text on folded quotes. */
  foldLabel?: string
}

export interface BodyContent {
  /** From `sanitize`. Takes precedence over `text`. */
  html: SafeHtml | null
  text: string | null
}

export const PAPER_CSS = `
:host { display: block; padding: 12px 14px; border-radius: 8px; background: #fff; color: #222; color-scheme: light; font: 15px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; overflow-wrap: anywhere; }
.body { max-width: 100%; overflow-x: auto; }
img { max-width: 100%; height: auto; }
table { max-width: 100%; }
a { color: #1268bd; }
pre.text { white-space: pre-wrap; font: inherit; margin: 0; }
p.empty { color: #66717d; font-style: italic; margin: 0; }
details.fold > summary { cursor: pointer; color: #66717d; font-size: 13px; list-style: none; margin: 8px 0; }
details.fold > summary::-webkit-details-marker { display: none; }
blockquote { margin: 0 0 0 8px; padding-left: 10px; border-left: 2px solid #d6dce2; }
`

export const DARK_CSS = `
:host { background: #1e1f22; color: #e6e6e6; color-scheme: dark; }
.body *, .body *::before, .body *::after { color: #e6e6e6 !important; border-color: #555 !important; }
.body a, .body a * { color: #6cb6ff !important; }
.body table, .body tr, .body td, .body th, .body div, .body span, .body p { background-color: transparent !important; }
.body blockquote, .body blockquote *, .body .gmail_quote, .body .gmail_quote * { color: #9a9a9a !important; }
p.empty, details.fold > summary { color: #9a9a9a; }
blockquote { border-left-color: #555; }
`

const prefersDark = () => typeof matchMedia === 'function' && matchMedia('(prefers-color-scheme: dark)').matches

/**
 * Render a message body into `host`'s shadow root (created if needed), so the email's styles can't reach the page,
 * nor the page's the email. HTML gets quote folding; plain text folds its reply history. Re-rendering replaces it.
 */
export function renderBody(host: HTMLElement, content: BodyContent, { theme = 'paper', dark, foldLabel = '• • •  quoted text' }: RenderOptions = {}): ShadowRoot {
  const root = host.shadowRoot ?? host.attachShadow({ mode: 'open' })
  const css = theme === 'adaptive' && (dark ?? prefersDark()) ? PAPER_CSS + DARK_CSS : PAPER_CSS
  const doc = host.ownerDocument
  root.innerHTML = `<style>${css}</style>`
  if (content.html !== null) {
    const body = doc.createElement('div')
    body.className = 'body'
    body.innerHTML = content.html
    root.append(body)
    foldQuotes(body, foldLabel)
  } else if (content.text !== null) {
    const { own, quoted } = splitQuoted(content.text)
    root.append(pre(doc, own))
    if (quoted !== null) {
      const details = doc.createElement('details')
      details.className = 'fold'
      const summary = doc.createElement('summary')
      summary.textContent = foldLabel
      details.append(summary, pre(doc, quoted))
      root.append(details)
    }
  } else {
    const empty = doc.createElement('p')
    empty.className = 'empty'
    empty.textContent = '(no content)'
    root.append(empty)
  }
  return root
}

function pre(doc: Document, text: string): HTMLPreElement {
  const el = doc.createElement('pre')
  el.className = 'text'
  el.textContent = text
  return el
}
