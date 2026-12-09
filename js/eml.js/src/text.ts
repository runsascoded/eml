/** Plain-text helpers: what a message itself says, apart from the history it quotes or forwards. */

/** Where quoted or forwarded history starts in a message's text (one block or `<br>` per line). */
const HISTORY_RES = [
  /^\s*-{2,}\s*Forwarded message\s*-{2,}/im, // Gmail, Superhuman
  /^\s*-{2,}\s*Original Message\s*-{2,}/im, // Outlook (older), Yahoo
  /^\s*Begin forwarded message:/im, // Apple Mail
  /^\s*On\s.{8,250}?\bwrote:/ims, // Gmail, Apple Mail reply attribution (may wrap onto a second line)
  /^\s*From:\s.{1,250}?\n\s*(Sent|Date):\s/im, // Outlook reply/forward header
  /^\s*>/m, // plain-text quoting
]
const FORWARD_MARKER_RE = /^\s*(-{2,}\s*Forwarded message\s*-{2,}|Begin forwarded message:)/i
const HEADER_LINE_RE = /^\s*(From|Date|Sent|Subject|To|Cc):/i

/** The text before any quoted or forwarded history. */
export function ownText(text: string): string {
  const cut = Math.min(...HISTORY_RES.map(re => text.search(re)).filter(i => i >= 0), text.length)
  return text.slice(0, cut)
}

/** A forwarded message's header (marker line, then From/Date/Subject/To/Cc lines) → the forwarded text after it. */
export function forwardedText(text: string): string {
  const lines = text.split('\n')
  const marker = lines.findIndex(line => FORWARD_MARKER_RE.test(line))
  if (marker < 0) return ''
  let i = marker + 1
  while (i < lines.length && (HEADER_LINE_RE.test(lines[i]) || !lines[i].trim())) i++
  return lines.slice(i).join('\n')
}

const squash = (s: string) => s.replace(/\s+/g, ' ').trim()

/** One-line preview: the message's own words; for a bare forward, the forwarded words. */
export function previewText(text: string, max = 200): string {
  const own = squash(ownText(text))
  return (own || squash(ownText(forwardedText(text))) || squash(text)).slice(0, max)
}

const ATTRIBUTION_RE = /^\s*On\s.{8,250}?\bwrote:\s*$/i

/** Whether reply history (not a forward) starts at `lines[i]`. */
function startsReplyHistory(lines: string[], i: number): boolean {
  const line = lines[i]
  const next = lines[i + 1]
  if (/^\s*>/.test(line) || /^\s*-{2,}\s*Original Message\s*-{2,}/i.test(line)) return true
  if (/^\s*On\s/i.test(line) && (ATTRIBUTION_RE.test(line) || (next !== undefined && ATTRIBUTION_RE.test(`${line} ${next}`)))) return true
  return /^\s*From:\s/i.test(line) && next !== undefined && /^\s*(Sent|Date):\s/i.test(next)
}

/**
 * Plain text split where its reply history starts (an "On … wrote:" attribution, `>` quoting, an Outlook
 * `From:`/`Sent:` header, "Original Message"), for folding. Forwarded messages stay in `own`: they are what their
 * email is about. A message that is all history isn't split.
 */
export function splitQuoted(text: string): { own: string; quoted: string | null } {
  const lines = text.split('\n')
  for (let i = 0; i < lines.length; i++) {
    if (FORWARD_MARKER_RE.test(lines[i])) {
      while (i + 1 < lines.length && (HEADER_LINE_RE.test(lines[i + 1]) || !lines[i + 1].trim())) i++
      continue
    }
    if (startsReplyHistory(lines, i)) {
      const own = lines.slice(0, i).join('\n')
      return own.trim() ? { own, quoted: lines.slice(i).join('\n') } : { own: text, quoted: null }
    }
  }
  return { own: text, quoted: null }
}
