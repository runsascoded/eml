/** Quote folding for rendered email HTML: quoted history collapses behind a toggle, forwarded messages stay open. */

/** Quoted history as Gmail, Apple Mail, Outlook and Yahoo mark it up. `id`s are matched by suffix: `sanitize` prefixes them. */
export const QUOTE_SELECTOR = ".gmail_quote, blockquote[type='cite'], [id$='divRplyFwdMsg'], [id$='appendonsend'], [id*='yahoo_quoted']"
const FORWARD_RE = /-{2,}\s*Forwarded message\s*-{2,}|Begin forwarded message:/i
const ATTRIBUTION_RE = /^\s*On\s.{8,250}?\bwrote:\s*$/is

/** Outlook's reply divider: the history follows it as siblings, not inside it. */
const isOutlookDivider = (el: Element) => /(divRplyFwdMsg|appendonsend)$/.test(el.id)

/** Up to `limit` characters of text that precede `el` in its document. */
function textBefore(el: Element, limit = 400): string {
  let out = ''
  for (let node: Node | null = el; node && out.length < limit; node = node.parentNode) {
    for (let sib = node.previousSibling; sib && out.length < limit; sib = sib.previousSibling) out = (sib.textContent ?? '') + out
  }
  return out.slice(-limit)
}

/**
 * Whether quote markup `el` holds a forwarded message (the substance of its email, not history to hide). Gmail and
 * Superhuman put the forward header just before or atop a `.gmail_quote`, Apple Mail before a `blockquote`, Outlook in
 * its divider (`Subject: FW:`).
 */
export function isForward(el: Element): boolean {
  const before = textBefore(el)
  const marker = before.search(FORWARD_RE)
  if (marker >= 0 && !/\bwrote:/.test(before.slice(marker))) return true
  const head = (el.textContent ?? '').slice(0, 400)
  return /^\s*(-{2,}\s*Forwarded message|Begin forwarded message)/i.test(head)
    || (isOutlookDivider(el) && /Subject:\s*(FW|Fwd?):/i.test(head))
}

function fold(first: Element, label: string, rest: boolean): HTMLDetailsElement {
  const doc = first.ownerDocument
  const details = doc.createElement('details')
  details.className = 'fold'
  const summary = doc.createElement('summary')
  summary.textContent = label
  first.replaceWith(details)
  details.append(summary, first)
  if (rest) while (details.nextSibling) details.append(details.nextSibling)
  return details
}

/**
 * Collapse quoted history in `root` behind `<details class="fold">` toggles; forwarded messages stay open (their own
 * quoted history still folds). Without quote markup, an "On … wrote:" line and what follows it fold. Returns the
 * number of folds made.
 */
export function foldQuotes(root: ParentNode, label = '• • •  quoted text'): number {
  let folds = 0
  let forwards = 0
  root.querySelectorAll(QUOTE_SELECTOR).forEach(q => {
    if (q.closest('details.fold')) return
    if (isForward(q)) { forwards++; return }
    fold(q, label, isOutlookDivider(q))
    folds++
  })
  if (folds || forwards) return folds
  for (const el of root.querySelectorAll('div, p')) {
    if (el.children.length === 0 && ATTRIBUTION_RE.test(el.textContent ?? '')) {
      fold(el, label, true)
      return 1
    }
  }
  return 0
}
