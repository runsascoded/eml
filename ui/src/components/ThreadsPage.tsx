import { useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { useInfiniteQuery } from '@tanstack/react-query'
import { defStringParam, useUrlState } from 'use-prms'
import type { ThreadPage } from 'eml.js'
import { ThreadList } from 'eml.js/react'
import { getJson } from '../api'
import { useTheme } from '../theme'
import { ThreadNav } from './ThreadViewer'
import './ThreadViewer.scss'

/** The search box; remounted (`key`) when the URL's query changes, so it shows that query. */
function SearchForm({ initial, onSearch }: { initial: string; onSearch: (q: string) => void }) {
  const [input, setInput] = useState(initial)
  return (
    <form className="threads-search" onSubmit={e => { e.preventDefault(); onSearch(input.trim()) }}>
      <input type="search" placeholder="Search all mail" value={input} onChange={e => setInput(e.target.value)} aria-label="Search all mail" />
      <button type="submit">Search</button>
    </form>
  )
}

/** `/threads?q=`: every thread, latest first, or those with a message matching every search word. */
export function ThreadsPage() {
  const navigate = useNavigate()
  const { actualTheme } = useTheme()
  const [q, setQ] = useUrlState('q', defStringParam(''))
  const query = useInfiniteQuery({
    queryKey: ['threads', q],
    initialPageParam: '',
    queryFn: ({ pageParam }) => getJson<ThreadPage>(`/api/threads?${new URLSearchParams({ ...(q ? { q } : {}), ...(pageParam ? { cursor: pageParam } : {}) })}`),
    getNextPageParam: page => page.next ?? undefined,
  })
  const threads = query.data?.pages.flatMap(p => p.threads) ?? []
  return (
    <div className="threads-page">
      <ThreadNav />
      <SearchForm key={q} initial={q} onSearch={setQ} />
      {query.error && <div className="error">{query.error.message}</div>}
      <ThreadList
        threads={threads}
        threadHref={t => `/thread/${t.id}`}
        onSelect={t => navigate(`/thread/${t.id}`)}
        hasMore={query.hasNextPage}
        onLoadMore={() => void query.fetchNextPage()}
        loading={query.isFetching}
        empty={q ? `No threads match “${q}”.` : 'No threads.'}
        dark={actualTheme === 'dark'}
      />
    </div>
  )
}
