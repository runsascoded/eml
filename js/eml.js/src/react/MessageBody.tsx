import { useLayoutEffect, useMemo, useRef, useState } from 'react'
import { renderBody, type Theme } from '../render'
import { sanitize } from '../sanitize'
import type { Body } from '../types'

export interface MessageBodyProps {
  body: Pick<Body, 'html' | 'text'>
  /** Resolves `cid:` images to URLs (see `sanitize`). Keep it stable (memoized): a new one re-sanitizes. */
  resolveCid?: (contentId: string) => string | undefined
  theme?: Theme
  dark?: boolean
  foldLabel?: string
}

/**
 * A message's body: sender HTML sanitized (once per remote-images choice) and rendered in a shadow root, quoted history
 * folded. Remote images stay blocked behind a "Load N remote images" button.
 */
export function MessageBody({ body, resolveCid, theme, dark, foldLabel }: MessageBodyProps) {
  const host = useRef<HTMLDivElement>(null)
  const [remote, setRemote] = useState(false)
  const clean = useMemo(() => body.html ? sanitize(body.html, { remote, cid: resolveCid }) : null, [body.html, remote, resolveCid])
  useLayoutEffect(() => {
    if (host.current) renderBody(host.current, { html: clean?.html ?? null, text: body.text }, { theme, dark, foldLabel })
  }, [clean, body.text, theme, dark, foldLabel])
  const blocked = clean?.blocked ?? 0
  return (
    <div className="eml-body" data-eml-dark={dark || undefined}>
      {blocked > 0 && (
        <button type="button" className="eml-load-remote" onClick={() => setRemote(true)}>
          Load {blocked} remote image{blocked === 1 ? '' : 's'}
        </button>
      )}
      <div ref={host} className="eml-body-content" />
    </div>
  )
}
