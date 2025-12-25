import { useState } from 'react'
import { useParams, Link } from 'react-router-dom'
import { useFolderDetail, useFolders, useFolderMessages } from '../hooks/useApi'
import { SyncRunsList } from './SyncRunsList'
import './FolderDetail.scss'

function formatDate(iso: string): string {
  return new Date(iso).toLocaleString()
}

const PAGE_SIZE = 50

export function FolderDetail() {
  const { folder } = useParams<{ folder: string }>()
  const [page, setPage] = useState(0)
  // Use "_" as the account for single-account FS-based layout
  const account = '_'
  const { data, loading } = useFolderDetail(account, folder || null)
  const { folders } = useFolders()
  const { data: messagesData, loading: messagesLoading } = useFolderMessages(folder || null, PAGE_SIZE, page * PAGE_SIZE)

  if (loading && !data) {
    return <div className="folder-detail loading">Loading...</div>
  }

  if (!data) {
    return (
      <div className="folder-detail not-found">
        <h1>Folder Not Found</h1>
        <Link to="/">Back to Dashboard</Link>
      </div>
    )
  }

  return (
    <div className="folder-detail">
      <nav className="breadcrumb">
        <Link to="/admin">Dashboard</Link>
        <span>/</span>
        <span>{data.folder}</span>
      </nav>

      <header className="folder-header">
        <h1>
          <span className="folder-name">{data.folder}</span>
        </h1>
      </header>

      <aside className="folder-sidebar">
        <h3>Folders</h3>
        <ul className="folder-list">
          {folders.map((f) => {
            const isActive = f.folder === data.folder
            return (
              <li key={f.folder}>
                <Link
                  to={`/admin/folder/${encodeURIComponent(f.folder)}`}
                  className={isActive ? 'active' : ''}
                >
                  {f.folder}
                  <span className="count">{f.count.toLocaleString()}</span>
                </Link>
              </li>
            )
          })}
        </ul>
      </aside>

      <main className="folder-content">
        <section className="stats-section">
          <div className="stat">
            <span className="value">{data.server_uids.toLocaleString()}</span>
            <span className="label">Server UIDs</span>
          </div>
          <div className="stat">
            <span className="value">{data.pulled_uids.toLocaleString()}</span>
            <span className="label">Pulled</span>
          </div>
          {data.uidvalidity && (
            <div className="stat">
              <span className="value mono">{data.uidvalidity}</span>
              <span className="label">UIDVALIDITY</span>
            </div>
          )}
        </section>

        <section className="sync-runs-section">
          <h2>Recent Sync Runs</h2>
          {data.sync_runs.length === 0 ? (
            <p className="empty">No sync runs for this folder</p>
          ) : (
            <SyncRunsList runs={data.sync_runs} compact />
          )}
        </section>

        <section className="messages-section">
          <h2>
            Messages
            {messagesData && ` (${messagesData.total.toLocaleString()})`}
          </h2>
          {messagesLoading && !messagesData ? (
            <p className="loading">Loading messages...</p>
          ) : !messagesData || messagesData.messages.length === 0 ? (
            <p className="empty">No emails in this folder</p>
          ) : (
            <>
              <table className="messages-table">
                <thead>
                  <tr>
                    <th>Subject</th>
                    <th>From</th>
                    <th>Date</th>
                  </tr>
                </thead>
                <tbody>
                  {messagesData.messages.map((m) => (
                    <tr key={m.path}>
                      <td className="subject">
                        {m.thread_slug ? (
                          <Link to={`/thread/${m.thread_slug}`}>{m.subject || '(no subject)'}</Link>
                        ) : (
                          <Link to={`/email/${m.path}`}>{m.subject || '(no subject)'}</Link>
                        )}
                      </td>
                      <td className="from">{m.from_addr || '-'}</td>
                      <td className="date">{m.date ? formatDate(m.date) : '-'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {messagesData.total > PAGE_SIZE && (
                <div className="pagination">
                  <button
                    disabled={page === 0}
                    onClick={() => setPage(p => p - 1)}
                  >
                    Previous
                  </button>
                  <span>
                    Page {page + 1} of {Math.ceil(messagesData.total / PAGE_SIZE)}
                  </span>
                  <button
                    disabled={(page + 1) * PAGE_SIZE >= messagesData.total}
                    onClick={() => setPage(p => p + 1)}
                  >
                    Next
                  </button>
                </div>
              )}
            </>
          )}
        </section>
      </main>
    </div>
  )
}
