import type { MouseEvent, ReactNode } from 'react'
import { displayName } from '../address'
import { formatFullDate, formatShortDate, type DateOptions } from '../date'
import { shortName } from '../format'
import type { ThreadSummary } from '../types'

export interface ThreadListProps {
  threads: ThreadSummary[]
  /** A thread's URL: rows become links (open in a new tab with the usual modifiers). */
  threadHref?: (thread: ThreadSummary) => string
  /** Called on a plain click (instead of following `threadHref`), e.g. to route client-side. */
  onSelect?: (thread: ThreadSummary) => void
  selectedId?: string
  /** Show "Load more" (calls `onLoadMore`). */
  hasMore?: boolean
  onLoadMore?: () => void
  loading?: boolean
  /** Shown when `threads` is empty and not loading. */
  empty?: ReactNode
  dark?: boolean
  dateOptions?: DateOptions
}

/** Who's on a thread, compactly: one sender's full name, else first names ("Pat, Sam, Jo …"). */
export function participantsLabel(participants: ThreadSummary['participants'], max = 3): string {
  if (participants.length === 0) return '(unknown)'
  if (participants.length === 1) return displayName(participants[0])
  const names = participants.slice(0, max).map(shortName).join(', ')
  return participants.length > max ? `${names} …` : names
}

const plainClick = (e: MouseEvent) => e.button === 0 && !e.metaKey && !e.ctrlKey && !e.shiftKey && !e.altKey

/** A list of threads (browse or search results): who, subject, preview, date. */
export function ThreadList({ threads, threadHref, onSelect, selectedId, hasMore, onLoadMore, loading, empty, dark, dateOptions }: ThreadListProps) {
  return (
    <div className="eml-thread-list" data-eml-dark={dark || undefined}>
      {threads.length === 0
        ? !loading && <p className="eml-thread-list-empty">{empty ?? 'No threads.'}</p>
        : (
          <ol className="eml-thread-rows">
            {threads.map(t => {
              const content = (
                <>
                  <span className="eml-row-who">
                    <span className="eml-row-names">{participantsLabel(t.participants)}</span>
                    {t.count > 1 && <span className="eml-row-count">{t.count}</span>}
                  </span>
                  <span className="eml-row-what">
                    <span className="eml-row-subject">{t.subject || '(no subject)'}</span>
                    {t.snippet && <span className="eml-row-snippet">{t.snippet}</span>}
                  </span>
                  {t.hasAttachments && <span className="eml-attachment-flag" title="Has attachments">📎</span>}
                  <time className="eml-row-date" dateTime={t.lastAt} title={formatFullDate(t.lastAt, dateOptions)}>{formatShortDate(t.lastAt, dateOptions)}</time>
                </>
              )
              const href = threadHref?.(t)
              return (
                <li key={t.id} className="eml-row" data-selected={t.id === selectedId || undefined}>
                  {href !== undefined
                    ? <a className="eml-row-link" href={href} onClick={e => { if (onSelect && plainClick(e)) { e.preventDefault(); onSelect(t) } }}>{content}</a>
                    : <button type="button" className="eml-row-link" onClick={() => onSelect?.(t)}>{content}</button>}
                </li>
              )
            })}
          </ol>
        )}
      {loading && <p className="eml-status" role="status">Loading…</p>}
      {hasMore && !loading && <button type="button" className="eml-load-more" onClick={onLoadMore}>Load more</button>}
    </div>
  )
}
