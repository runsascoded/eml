import { useEffect, useMemo } from 'react'
import { Link, useLocation, useNavigate, useParams } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { useUrlState, type Param } from 'use-prms'
import type { Body, Message, Thread as ThreadT } from 'eml.js'
import { Thread, defaultExpanded } from 'eml.js/react'
import { getJson } from '../api'
import { useTheme } from '../theme'
import './ThreadViewer.scss'

const loadBody = (m: Message) => getJson<Body>(`/api/messages/${m.id}`)

/** `?m=` holds the open messages' indices ("0+3"); absent means the default (the latest, plus a linked one). */
const indicesParam: Param<number[] | undefined> = {
  encode: v => v?.join(' '),
  decode: s => s === undefined ? undefined : s === '' ? [] : s.split(' ').map(Number).filter(Number.isInteger),
}

/** `/thread/<slug>`, or an older `/thread/<Message-ID>` link (redirected to its thread). */
export function ThreadViewer() {
  const { '*': param = '' } = useParams()
  const decoded = decodeURIComponent(param)
  return decoded.includes('@') || decoded.startsWith('<')
    ? <MessageIdRedirect messageId={decoded} />
    : <ThreadPage slug={param} />
}

function ThreadPage({ slug }: { slug: string }) {
  const { actualTheme } = useTheme()
  const { hash } = useLocation()
  const linkedId = hash.startsWith('#m-') ? hash.slice(3) : undefined
  const { data: thread, error, isLoading } = useQuery({
    queryKey: ['thread', slug],
    queryFn: () => getJson<ThreadT>(`/api/threads/${slug}`),
  })
  const [indices, setIndices] = useUrlState('m', indicesParam)
  const expanded = useMemo(() => {
    if (!thread) return undefined
    if (indices === undefined) return defaultExpanded(thread, linkedId)
    return new Set(indices.map(i => thread.messages[i]?.id).filter((id): id is string => id !== undefined))
  }, [thread, indices, linkedId])
  return (
    <div className="thread-viewer">
      <ThreadNav />
      {isLoading && <div className="status">Loading…</div>}
      {error && <div className="error">{error.message}</div>}
      {thread && expanded && (
        <Thread
          thread={thread}
          loadBody={loadBody}
          expanded={expanded}
          onExpandedChange={next => setIndices(thread.messages.flatMap((m, i) => next.has(m.id) ? [i] : []))}
          linkedId={linkedId}
          messageHref={m => `/m/${m.id}`}
          theme="adaptive"
          dark={actualTheme === 'dark'}
        />
      )}
    </div>
  )
}

export function ThreadNav() {
  return (
    <nav className="thread-nav">
      <Link to="/">← Folders</Link>
      <Link to="/threads">All threads</Link>
    </nav>
  )
}

function Redirect({ url, error }: { url: string | undefined; error: Error | null }) {
  const navigate = useNavigate()
  useEffect(() => {
    if (url) navigate(url, { replace: true })
  }, [url, navigate])
  return <div className="thread-viewer"><ThreadNav />{error ? <div className="error">{error.message}</div> : <div className="status">Opening…</div>}</div>
}

function MessageIdRedirect({ messageId }: { messageId: string }) {
  const { data, error } = useQuery({
    queryKey: ['thread-of', messageId],
    queryFn: () => getJson<{ thread_slug: string | null; messages: { id: string; message_id: string | null }[] }>(`/api/thread/${encodeURIComponent(messageId)}`),
  })
  const id = data?.messages.find(m => m.message_id === messageId)?.id
  return <Redirect url={data?.thread_slug ? `/thread/${data.thread_slug}${id ? `#m-${id}` : ''}` : undefined} error={error} />
}

/** `/m/<id>`: a message's permalink, resolved to its thread. */
export function MessageRedirect() {
  const { id = '' } = useParams()
  const { data, error } = useQuery({
    queryKey: ['message-thread', id],
    queryFn: () => getJson<{ threadId: string }>(`/api/messages/${id}/thread`),
  })
  return <Redirect url={data && `/thread/${data.threadId}#m-${id}`} error={error} />
}
