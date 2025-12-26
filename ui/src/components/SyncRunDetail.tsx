import { useState, useCallback, useMemo, useEffect } from 'react'
import { useParams, Link } from 'react-router-dom'
import { useUrlParams, intParam, type Param } from '@rdub/use-url-params'
import { useHotkeys, ShortcutsModal, formatCombination, parseCombinationId } from '@rdub/use-hotkeys'
import { useSyncRunDetail } from '../hooks/useApi'
import './SyncRunDetail.scss'

type ResultFilter = 'all' | 'fetched' | 'skipped' | 'failed'

const PAGE_SIZE = 50

// Short codes for URL params: ?t=n (new/fetched), ?t=s (skipped), ?t=f (failed), omit for all
const FILTER_CODES: [ResultFilter, string][] = [
  ['all', ''],
  ['fetched', 'n'],
  ['skipped', 's'],
  ['failed', 'f'],
]

// Custom param that uses short codes but omits 'all' from URL entirely
const filterParam: Param<ResultFilter> = {
  encode: (value) => {
    if (value === 'all') return undefined
    const entry = FILTER_CODES.find(([v]) => v === value)
    return entry?.[1]
  },
  decode: (encoded) => {
    if (encoded === undefined) return 'all'
    const entry = FILTER_CODES.find(([, c]) => c === encoded)
    return entry?.[0] ?? 'all'
  },
}

const HOTKEYS = {
  'a': 'filter:all',
  'n': 'filter:new',
  's': 'filter:skipped',
  'f': 'filter:failed',
  'j': 'page:next',
  'k': 'page:prev',
  'g g': 'page:first',
  'shift+g': 'page:last',
  '?': 'help:shortcuts',
}

const HOTKEY_DESCRIPTIONS: Record<string, string> = {
  'filter:all': 'Show all messages',
  'filter:new': 'Show new/fetched messages',
  'filter:skipped': 'Show skipped messages',
  'filter:failed': 'Show failed messages',
  'page:next': 'Next page',
  'page:prev': 'Previous page',
  'page:first': 'First page',
  'page:last': 'Last page',
  'help:shortcuts': 'Show keyboard shortcuts',
}

function formatDateTime(iso: string): string {
  return new Date(iso).toLocaleString()
}

function formatDuration(startedAt: string, endedAt: string | null): string {
  const start = new Date(startedAt)
  const end = endedAt ? new Date(endedAt) : new Date()
  const diff = Math.floor((end.getTime() - start.getTime()) / 1000)

  if (diff < 60) return `${diff} seconds`
  if (diff < 3600) return `${Math.floor(diff / 60)}m ${diff % 60}s`
  return `${Math.floor(diff / 3600)}h ${Math.floor((diff % 3600) / 60)}m`
}

function formatRelativeTime(iso: string | null): string {
  if (!iso) return '-'
  const date = new Date(iso)
  const now = new Date()
  const diffSec = Math.floor((now.getTime() - date.getTime()) / 1000)

  if (diffSec < 60) return `${diffSec}s ago`
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`
  if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`
  // For older, show time
  return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
}

export function SyncRunDetail() {
  const { runId } = useParams<{ runId: string }>()
  const [showShortcuts, setShowShortcuts] = useState(false)

  // URL state for filter and page (short param names: t=type, p=page)
  const urlParams = useMemo(() => ({
    t: filterParam,
    p: intParam(0),
  }), [])
  const { values, setValues } = useUrlParams(urlParams)
  const filter = values.t
  const page = values.p

  const offset = page * PAGE_SIZE
  const { run, messages, total, loading } = useSyncRunDetail(
    runId ? parseInt(runId) : null,
    filter,
    PAGE_SIZE,
    offset,
  )
  const totalPages = Math.ceil(total / PAGE_SIZE)

  const handleFilterChange = useCallback((newFilter: ResultFilter) => {
    setValues({ t: newFilter, p: 0 })
  }, [setValues])

  const setPage = useCallback((newPage: number) => {
    setValues({ p: newPage })
  }, [setValues])

  // Hotkey handlers
  const hotkeyHandlers = useMemo(() => ({
    'filter:all': () => handleFilterChange('all'),
    'filter:new': () => handleFilterChange('fetched'),
    'filter:skipped': () => handleFilterChange('skipped'),
    'filter:failed': () => handleFilterChange('failed'),
    'page:next': () => { if (page < totalPages - 1) setPage(page + 1) },
    'page:prev': () => { if (page > 0) setPage(page - 1) },
    'page:first': () => setPage(0),
    'page:last': () => { if (totalPages > 0) setPage(totalPages - 1) },
    'help:shortcuts': () => setShowShortcuts(true),
  }), [handleFilterChange, page, totalPages, setPage])

  useHotkeys(HOTKEYS, hotkeyHandlers)

  // Update page title and favicon with sync status when running
  useEffect(() => {
    const favicon = document.querySelector('link[rel="icon"]') as HTMLLinkElement | null
    const defaultFavicon = '/mail.svg'

    if (run?.status === 'running' && run.operation) {
      // Update favicon to show push/pull arrow
      if (favicon) {
        favicon.href = run.operation === 'push' ? '/push.svg' : '/pull.svg'
      }

      // Compact title: "3% 917/32,979 INBOX g"
      const completed = run.fetched + run.skipped + run.failed
      const pct = run.total ? `${Math.round((completed / run.total) * 100)}%` : ''
      const progress = run.total ? `${completed.toLocaleString()}/${run.total.toLocaleString()}` : ''
      // Skip folder if it's "*" (all folders)
      const folder = run.folder && run.folder !== '*' ? run.folder : ''
      const account = run.account || ''
      const parts = [pct, progress, folder, account].filter(Boolean)
      document.title = parts.join(' ')
    } else {
      document.title = `Sync #${run?.id || runId} - EML`
      if (favicon) favicon.href = defaultFavicon
    }
    // Restore on unmount
    return () => {
      document.title = 'EML Admin'
      if (favicon) favicon.href = defaultFavicon
    }
  }, [run?.status, run?.operation, run?.fetched, run?.skipped, run?.failed, run?.total, run?.folder, run?.account, run?.id, runId])

  if (loading && !run) {
    return <div className="sync-run-detail loading">Loading...</div>
  }

  if (!run) {
    return (
      <div className="sync-run-detail not-found">
        <h1>Sync Run Not Found</h1>
        <Link to="/">Back to Dashboard</Link>
      </div>
    )
  }

  return (
    <div className="sync-run-detail">
      <nav className="breadcrumb">
        <Link to="/">Dashboard</Link>
        <span>/</span>
        <span>Sync Run #{run.id}</span>
      </nav>

      <header className="run-header">
        <h1>
          <span className="operation">{run.operation}</span>
          <code className="folder">{run.account}/{run.folder}</code>
          <span className={`status-badge status-${run.status}`}>{run.status}</span>
          {run.status === 'running' && <span className="live-indicator" title="Live updates enabled" />}
        </h1>
      </header>

      <section className="run-info">
        <div className="info-grid">
          <div className="info-item">
            <label>Started</label>
            <span>{formatDateTime(run.started_at)}</span>
          </div>
          <div className="info-item">
            <label>Duration</label>
            <span>{formatDuration(run.started_at, run.ended_at)}</span>
          </div>
          <div className="info-item">
            <label>Total Messages</label>
            <span>{run.total.toLocaleString()}</span>
          </div>
        </div>

        <div className="stats-bar">
          <button className={`stat all ${filter === 'all' ? 'active' : ''}`} onClick={() => handleFilterChange('all')}>
            <span className="value">{(run.fetched + run.skipped + run.failed).toLocaleString()}</span>
            <span className="label">All</span>
          </button>
          <button className={`stat ${run.operation === 'push' ? 'pushed' : 'new'} ${filter === 'fetched' ? 'active' : ''}`} onClick={() => handleFilterChange('fetched')}>
            <span className="value">{run.fetched.toLocaleString()}</span>
            <span className="label">{run.operation === 'push' ? 'Pushed' : 'New'}</span>
          </button>
          <button className={`stat skipped ${filter === 'skipped' ? 'active' : ''}`} onClick={() => handleFilterChange('skipped')}>
            <span className="value">{run.skipped.toLocaleString()}</span>
            <span className="label">Skipped</span>
          </button>
          <button className={`stat failed ${filter === 'failed' ? 'active' : ''}`} onClick={() => handleFilterChange('failed')}>
            <span className="value">{run.failed.toLocaleString()}</span>
            <span className="label">Failed</span>
          </button>
        </div>

        {run.error_message && (
          <div className="error-message">
            <strong>Error:</strong> {run.error_message}
          </div>
        )}
      </section>

      <section className="messages-section">
        <h2>Messages ({total.toLocaleString()}{filter !== 'all' ? ` ${filter}` : ''})</h2>
        {messages.length === 0 ? (
          <p className="empty">
            {filter === 'all'
              ? 'No messages recorded for this sync run'
              : `No ${filter} messages`}
          </p>
        ) : (
          <table className="messages-table">
            <thead>
              <tr>
                <th>UID</th>
                <th>Result</th>
                <th>Time</th>
                <th>Path / Error</th>
              </tr>
            </thead>
            <tbody>
              {messages.map((m) => (
                <tr key={m.uid} className={`status-${m.result}`}>
                  <td className="uid">
                    {m.path ? (
                      <Link to={`/email/${m.path}`}>{m.uid}</Link>
                    ) : m.message_id ? (
                      <Link to={`/thread/${m.message_id}`}>{m.uid}</Link>
                    ) : (
                      m.uid
                    )}
                  </td>
                  <td className="status">
                    <span className={`status-pill ${m.result}`}>
                      {m.result}
                    </span>
                  </td>
                  <td className="time" title={m.recorded_at || undefined}>
                    {formatRelativeTime(m.recorded_at)}
                  </td>
                  <td className="path">
                    {m.error ? (
                      <span className={m.result === 'failed' ? 'error-text' : 'skip-text'}>{m.error}</span>
                    ) : m.path ? (
                      <Link to={`/email/${m.path}`}>{m.path}</Link>
                    ) : (
                      <span className="no-path">-</span>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
        {totalPages > 1 && (
          <div className="pagination">
            <button
              disabled={page === 0}
              onClick={() => setPage(0)}
            >First</button>
            <button
              disabled={page === 0}
              onClick={() => setPage(page - 1)}
            >Prev</button>
            <span className="page-info">
              Page {page + 1} of {totalPages}
            </span>
            <button
              disabled={page >= totalPages - 1}
              onClick={() => setPage(page + 1)}
            >Next</button>
            <button
              disabled={page >= totalPages - 1}
              onClick={() => setPage(totalPages - 1)}
            >Last</button>
          </div>
        )}
      </section>
      <ShortcutsModal
        keymap={HOTKEYS}
        descriptions={HOTKEY_DESCRIPTIONS}
        isOpen={showShortcuts}
        onClose={() => setShowShortcuts(false)}
        autoRegisterOpen={false}
      >
        {({ groups, close }) => (
          <div className="shortcuts-backdrop" onClick={(e) => e.target === e.currentTarget && close()}>
            <div className="shortcuts-modal" role="dialog" aria-modal="true" aria-label="Keyboard shortcuts">
              <div className="shortcuts-header">
                <h2>Keyboard Shortcuts</h2>
                <button className="close-btn" onClick={close} aria-label="Close">×</button>
              </div>
              {groups.map((group) => (
                <div key={group.name} className="shortcut-group">
                  <h3>{group.name}</h3>
                  <dl>
                    {group.shortcuts.map(({ key, action, description }) => {
                      const combo = parseCombinationId(key)
                      const display = formatCombination(combo)
                      return (
                        <div key={action} className="shortcut-row">
                          <dt>{description}</dt>
                          <dd><kbd>{display.display}</kbd></dd>
                        </div>
                      )
                    })}
                  </dl>
                </div>
              ))}
            </div>
          </div>
        )}
      </ShortcutsModal>
    </div>
  )
}
