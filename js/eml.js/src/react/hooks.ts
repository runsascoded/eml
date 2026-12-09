import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { hasBody, type Body, type Message, type Thread } from '../types'

export type LoadBody = (message: Message) => Promise<Body>

export interface ExpandedOptions {
  /** Controlled: the ids of the open messages. Pair with `onExpandedChange` (e.g. to keep them in the URL). */
  expanded?: ReadonlySet<string>
  /** Called with the next open set on every change (controlled or not). */
  onExpandedChange?: (expanded: Set<string>) => void
  /** A message to open, e.g. from a permalink. */
  linkedId?: string
}

/** What's open before the reader toggles anything: the latest message, plus the linked one. */
export function defaultExpanded(thread: Thread, linkedId?: string): Set<string> {
  const ids = new Set<string>()
  const last = thread.messages[thread.messages.length - 1]
  if (last) ids.add(last.id)
  if (linkedId && thread.messages.some(m => m.id === linkedId)) ids.add(linkedId)
  return ids
}

/**
 * Which messages are open. Toggles compute from the latest set, not the last rendered one, so several toggles before a
 * re-render (or before a controlling host's URL update lands) all apply.
 */
export function useExpanded(thread: Thread, { expanded, onExpandedChange, linkedId }: ExpandedOptions = {}) {
  const initial = useMemo(() => defaultExpanded(thread, linkedId), [thread, linkedId])
  const [internal, setInternal] = useState<{ threadId: string; ids: Set<string> } | null>(null)
  const own = internal?.threadId === thread.id ? internal.ids : null
  const open: ReadonlySet<string> = expanded ?? own ?? initial

  const latest = useRef(open)
  const rendered = useRef(open)
  if (rendered.current !== open) {
    rendered.current = open
    latest.current = open
  }
  const host = useRef({ controlled: expanded !== undefined, onExpandedChange, threadId: thread.id })
  host.current = { controlled: expanded !== undefined, onExpandedChange, threadId: thread.id }

  const set = useCallback((next: Set<string>) => {
    latest.current = next
    const { controlled, onExpandedChange, threadId } = host.current
    if (!controlled) setInternal({ threadId, ids: next })
    onExpandedChange?.(next)
  }, [])
  const toggle = useCallback((id: string) => {
    const next = new Set(latest.current)
    if (next.has(id)) next.delete(id)
    else next.add(id)
    set(next)
  }, [set])
  return { open, toggle, set }
}

export type BodyState =
  | { status: 'loading' }
  | { status: 'error'; error: Error }
  | { status: 'ready'; body: Body }

/** A message's body: inline if the thread carried it, else loaded once (per `cache`) with `load`. */
export function useBody(message: Message, load: LoadBody | undefined, cache: Map<string, Promise<Body>>): BodyState {
  const inline = useMemo<BodyState | null>(
    () => hasBody(message) ? { status: 'ready', body: { html: message.html ?? null, text: message.text ?? null } } : null,
    [message],
  )
  const [loaded, setLoaded] = useState<{ id: string; state: BodyState } | null>(null)
  useEffect(() => {
    if (inline) return
    if (!load) {
      setLoaded({ id: message.id, state: { status: 'error', error: new Error('This message has no body, and no `loadBody` was given') } })
      return
    }
    let live = true
    let promise = cache.get(message.id)
    if (!promise) {
      promise = load(message)
      cache.set(message.id, promise)
      promise.catch(() => cache.delete(message.id))
    }
    promise.then(
      body => { if (live) setLoaded({ id: message.id, state: { status: 'ready', body } }) },
      (error: unknown) => { if (live) setLoaded({ id: message.id, state: { status: 'error', error: error instanceof Error ? error : new Error(String(error)) } }) },
    )
    return () => { live = false }
  }, [inline, load, cache, message])
  return inline ?? (loaded?.id === message.id ? loaded.state : { status: 'loading' })
}
