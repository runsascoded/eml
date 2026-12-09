import { createContext, memo, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { displayName } from '../address'
import { formatFullDate, formatShortDate, type DateOptions } from '../date'
import { messagePreview } from '../preview'
import type { Theme } from '../render'
import type { Attachment, Body, Message as MessageT, Thread as ThreadT } from '../types'
import { Addresses } from './Addresses'
import { Attachments } from './Attachments'
import { Avatar } from './Avatar'
import { useBody, useExpanded, type ExpandedOptions, type LoadBody } from './hooks'
import { MessageBody } from './MessageBody'

export interface ThreadProps extends ExpandedOptions {
  thread: ThreadT
  /** Loads a message whose body the thread omits. Called at most once per message (while the thread is shown). */
  loadBody?: LoadBody
  /** A message's permalink, for "Copy link". */
  messageHref?: (message: MessageT) => string
  /** Where to open an attachment (else `attachment.url`). */
  attachmentHref?: (message: MessageT, attachment: Attachment) => string | undefined
  /** Extra per-message actions, beside "Copy link". */
  actions?: (message: MessageT) => ReactNode
  /** Message bodies: `paper` (default) or `adaptive` (follows `dark`). */
  theme?: Theme
  /** Whether the host page is dark (the thread's chrome, and `adaptive` bodies). */
  dark?: boolean
  /** Show the subject and message count (default true). */
  showHeader?: boolean
  /** The DOM id of a message's element, for `#` links (default `m-<id>`). */
  anchorId?: (message: MessageT) => string
  /** Locale and time zone for dates. */
  dateOptions?: Omit<DateOptions, 'now'>
  className?: string
}

interface Host {
  loadBody?: LoadBody
  messageHref?: ThreadProps['messageHref']
  attachmentHref?: ThreadProps['attachmentHref']
  actions?: ThreadProps['actions']
  anchorId: (message: MessageT) => string
  dateOptions?: ThreadProps['dateOptions']
  cache: Map<string, Promise<Body>>
}

const HostContext = createContext<{ current: Host } | null>(null)
const useHostRef = () => useContext(HostContext)!
const useHost = () => useHostRef().current

const defaultAnchor = (message: MessageT) => `m-${message.id}`

/**
 * An email thread: a card per message, collapsed to a one-line preview except the latest (and a linked) one. Bodies
 * render sanitized in shadow roots; bodies the thread omits load on first expand, via `loadBody`.
 */
export function Thread(props: ThreadProps) {
  const { thread, theme, dark, showHeader = true, className } = props
  const { open, toggle, set } = useExpanded(thread, props)
  const threadId = thread.id
  const cache = useMemo(() => new Map<string, Promise<Body>>(), [threadId])
  const anchorId = props.anchorId ?? defaultAnchor
  const host = useRef<Host>(null!)
  host.current = { ...props, anchorId, cache }
  const { linkedId } = props
  useEffect(() => {
    const { anchorId } = host.current
    const message = linkedId ? thread.messages.find(m => m.id === linkedId) : undefined
    if (message) document.getElementById(anchorId(message))?.scrollIntoView?.({ block: 'start' })
  }, [threadId, linkedId])
  const n = thread.messages.length
  return (
    <HostContext.Provider value={host}>
      <div className={className ? `eml-thread ${className}` : 'eml-thread'} data-eml-dark={dark || undefined}>
        {showHeader && (
          <header className="eml-thread-header">
            <h1 className="eml-thread-subject">{thread.subject || '(no subject)'}</h1>
            <span className="eml-thread-count">{n} message{n === 1 ? '' : 's'}</span>
          </header>
        )}
        {n > 1 && (
          <div className="eml-thread-controls">
            <button type="button" onClick={() => set(new Set(thread.messages.map(m => m.id)))}>Expand all</button>
            <button type="button" onClick={() => set(new Set())}>Collapse all</button>
          </div>
        )}
        <div className="eml-messages">
          {thread.messages.map(m => <Message key={m.id} message={m} open={open.has(m.id)} onToggle={toggle} theme={theme} dark={dark} />)}
        </div>
      </div>
    </HostContext.Provider>
  )
}

interface MessageProps {
  message: MessageT
  open: boolean
  onToggle: (id: string) => void
  theme?: Theme
  dark?: boolean
}

/** Memoized: toggling one message re-renders only that one (a thread's HTML can run to megabytes). */
export const Message = memo(function Message({ message, open, onToggle, theme, dark }: MessageProps) {
  const host = useHost()
  const snippet = useMemo(() => messagePreview(message), [message])
  const count = message.attachments.length
  return (
    <article id={host.anchorId(message)} className="eml-message" data-open={open || undefined}>
      <header
        className="eml-message-header"
        role="button"
        tabIndex={0}
        aria-expanded={open}
        onClick={() => onToggle(message.id)}
        onKeyDown={e => {
          if (e.target === e.currentTarget && (e.key === 'Enter' || e.key === ' ')) {
            e.preventDefault()
            onToggle(message.id)
          }
        }}
      >
        <Avatar address={message.from} />
        <span className="eml-message-summary">
          <span className="eml-sender">{displayName(message.from)}</span>
          {!open && <span className="eml-snippet">{snippet}</span>}
        </span>
        {!open && count > 0 && <span className="eml-attachment-flag" title={`${count} attachment${count === 1 ? '' : 's'}`}>📎</span>}
        <time className="eml-date" dateTime={message.sentAt} title={formatFullDate(message.sentAt, host.dateOptions)}>
          {formatShortDate(message.sentAt, host.dateOptions)}
        </time>
      </header>
      {open && <OpenMessage message={message} theme={theme} dark={dark} />}
    </article>
  )
})

function OpenMessage({ message, theme, dark }: { message: MessageT; theme?: Theme; dark?: boolean }) {
  const host = useHost()
  const state = useBody(message, host.loadBody, host.cache)
  const [full, setFull] = useState(false)
  const [copied, setCopied] = useState(false)
  const href = host.messageHref?.(message)
  const attachments = state.status === 'ready' && state.body.attachments ? state.body.attachments : message.attachments
  const hostRef = useHostRef()
  const urlOf = useMemo(() => (a: Attachment) => hostRef.current.attachmentHref?.(message, a) ?? a.url, [hostRef, message])
  const resolveCid = useMemo(() => {
    const byCid = new Map(attachments.filter(a => a.contentId).map(a => [a.contentId!, a]))
    return (cid: string) => {
      const a = byCid.get(cid)
      return a && urlOf(a)
    }
  }, [attachments, urlOf])
  return (
    <div className="eml-message-content">
      <div className="eml-meta">
        <div className="eml-meta-addresses" onClick={() => setFull(f => !f)}>
          <Addresses label="From" addresses={[message.from]} full={full} dark={dark} />
          <Addresses label="To" addresses={message.to} full={full} dark={dark} />
          <Addresses label="Cc" addresses={message.cc} full={full} dark={dark} />
          <Addresses label="Bcc" addresses={message.bcc ?? []} full={full} dark={dark} />
        </div>
        <div className="eml-meta-row">
          <time className="eml-meta-date" dateTime={message.sentAt}>{formatFullDate(message.sentAt, host.dateOptions)}</time>
          <span className="eml-actions">
            {href !== undefined && (
              <button
                type="button"
                className="eml-copy-link"
                onClick={() => {
                  void navigator.clipboard.writeText(new URL(href, location.href).href).then(() => {
                    setCopied(true)
                    setTimeout(() => setCopied(false), 1500)
                  })
                }}
              >
                {copied ? 'Link copied' : 'Copy link'}
              </button>
            )}
            {host.actions?.(message)}
          </span>
        </div>
      </div>
      {state.status === 'loading' && <div className="eml-status" role="status">Loading…</div>}
      {state.status === 'error' && <div className="eml-status eml-error" role="alert">{state.error.message}</div>}
      {state.status === 'ready' && <MessageBody body={state.body} resolveCid={resolveCid} theme={theme} dark={dark} />}
      <Attachments attachments={attachments.filter(a => !a.inline)} href={urlOf} />
    </div>
  )
}
