import DOMPurify from 'dompurify'

/** Sanitized sender HTML: the only HTML `renderBody` accepts. */
export type SafeHtml = string & { readonly __brand: 'SafeHtml' }

export interface SanitizeOptions {
  /** Load remote images and backgrounds. Off by default: a loaded image tells the sender who read the message, and when. */
  remote?: boolean
  /** Resolves a `cid:` image (an inline attachment's `Content-ID`) to a URL the host serves it at. */
  cid?: (contentId: string) => string | undefined
}

export interface Sanitized {
  html: SafeHtml
  /** Remote resources removed (images, backgrounds, stylesheet `url()`s and `@import`s); 0 when `remote`. */
  blocked: number
}

const FORBID_TAGS = ['form', 'input', 'button', 'textarea', 'select', 'link', 'meta', 'base', 'iframe', 'object', 'embed']
const REMOTE_RE = /^\s*(https?:)?\/\//i
const REMOTE_SRCSET_RE = /(^|,)\s*(https?:)?\/\//i
const REMOTE_URL_RE = /url\(\s*(['"]?)\s*(https?:)?\/\/[^)]*\)/gi
const REMOTE_IMPORT_RE = /@import\s+(url\()?\s*['"]?\s*(https?:)?\/\/[^;]*;?/gi
const IMAGE_SET_RE = /(?:-webkit-)?image-set\((?:[^()]|\([^()]*\))*\)/gi
const REMOTE_STRING_RE = /['"]\s*(https?:)?\/\//i
/** SVG elements whose `href` loads a resource (on `<a>`, `href` is a link). */
const SVG_LOADERS = new Set(['image', 'use', 'feimage'])

/**
 * Sender stylesheets in `<head>` (Outlook's, newsletters'), moved into the body so sanitizing keeps them. They're safe
 * to keep: `renderBody` scopes them to a shadow root.
 */
function hoistHeadStyles(html: string): string {
  if (!/<head[\s>]/i.test(html) || !/<style[\s>]/i.test(html)) return html
  const doc = new DOMParser().parseFromString(html, 'text/html')
  const styles = doc.head.querySelectorAll('style')
  if (!styles.length) return html
  doc.body.prepend(...styles)
  return doc.body.innerHTML
}

/**
 * Untrusted sender HTML → HTML safe to render on a signed-in host page: no scripts, event handlers, forms, frames or
 * `<base>`/`<meta>`/`<link>`; links open in a new tab without referrer; `id`/`name` values are prefixed
 * (`user-content-…`) so they can't clobber page globals; remote resources are dropped until `remote` is set. Sender
 * `<style>`s are kept (minus remote resources) for `renderBody`'s shadow root.
 */
export function sanitize(html: string, { remote = false, cid }: SanitizeOptions = {}): Sanitized {
  let blocked = 0
  const css = (s: string) => remote ? s : s
    .replace(REMOTE_IMPORT_RE, () => { blocked++; return '' })
    .replace(IMAGE_SET_RE, m => REMOTE_STRING_RE.test(m) || /url\(\s*['"]?\s*(https?:)?\/\//i.test(m) ? (blocked++, 'none') : m)
    .replace(REMOTE_URL_RE, () => { blocked++; return 'none' })
  const purify = DOMPurify()
  purify.addHook('uponSanitizeElement', node => {
    if (node.nodeName === 'STYLE' && node.textContent) node.textContent = css(node.textContent)
  })
  purify.addHook('uponSanitizeAttribute', (node, data) => {
    const name = data.attrName
    if (cid && name === 'src' && /^\s*cid:/i.test(data.attrValue)) {
      const url = cid(decodeURIComponent(data.attrValue.trim().slice(4)))
      if (url) data.attrValue = url
      return
    }
    if (remote) return
    const loads = name === 'src' || name === 'background' || name === 'poster'
      || ((name === 'href' || name === 'xlink:href') && SVG_LOADERS.has(node.nodeName.toLowerCase()))
    if (loads && REMOTE_RE.test(data.attrValue)) { blocked++; data.keepAttr = false }
    else if (name === 'srcset' && REMOTE_SRCSET_RE.test(data.attrValue)) { blocked++; data.keepAttr = false }
    else if (name === 'style') data.attrValue = css(data.attrValue)
  })
  purify.addHook('afterSanitizeAttributes', node => {
    if (node.nodeName === 'A') {
      node.setAttribute('target', '_blank')
      node.setAttribute('rel', 'noopener noreferrer nofollow')
    }
  })
  const clean = purify.sanitize(hoistHeadStyles(html), { FORBID_TAGS, SANITIZE_NAMED_PROPS: true, FORCE_BODY: true })
  return { html: clean as SafeHtml, blocked }
}
