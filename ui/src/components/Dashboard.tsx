import { useState, useCallback, useEffect } from 'react'
import { Link } from 'react-router-dom'
import { FolderNav } from './FolderNav'
import { SyncStatusBar } from './SyncStatusBar'
import { UIDSummary } from './UIDSummary'
import { FolderStats } from './FolderStats'
import { Histogram } from './Histogram'
import { RecentActivity } from './RecentActivity'
import { SyncRunsList } from './SyncRunsList'
import { Search } from './Search'
import { useAccounts, useFolders, useStatus, useRecent, useHistogram, useSyncStatus, useSyncRuns, useSSE, useFolderStats } from '../hooks/useApi'
import type { UIDStatus, PullActivity, SyncStatus } from '../types'

export function Dashboard() {
  // Account is derived from the folders list (first account found)
  const [account, setAccount] = useState<string | null>(null)
  const [folder, setFolder] = useState<string | null>(null)  // null = All folders
  const [lastUpdate, setLastUpdate] = useState<Date | null>(null)

  const { accounts } = useAccounts()
  const { folders } = useFolders()

  // Set account from first folder when folders load
  useEffect(() => {
    if (folders.length > 0 && !account) {
      setAccount(folders[0].account)
    }
  }, [folders, account])
  // When folder is null (All folders), don't filter by account to show all activity
  const effectiveAccount = folder === null ? null : account
  const { status, refresh: refreshStatus } = useStatus(account, folder)
  const { pulls, refresh: refreshRecent } = useRecent(effectiveAccount, folder)
  const { data: histogramData } = useHistogram(effectiveAccount, folder)
  const { sync, refresh: refreshSync } = useSyncStatus()
  const { runs, refresh: refreshRuns } = useSyncRuns(5)
  const { data: folderStats } = useFolderStats(account)

  const handleFolderSelect = useCallback((acc: string, fld: string | null) => {
    setAccount(acc)
    setFolder(fld)
  }, [])

  const handleStatusUpdate = useCallback((s: UIDStatus) => {
    // Refresh if viewing all folders or if matching specific folder
    if (s.account === account && (folder === null || s.folder === folder)) {
      refreshStatus()
      setLastUpdate(new Date())
    }
  }, [account, folder, refreshStatus])

  const handleRecentUpdate = useCallback((_pulls: PullActivity[]) => {
    refreshRecent()
  }, [refreshRecent])

  const handleSyncUpdate = useCallback((_sync: SyncStatus) => {
    refreshSync()
    refreshRuns()
  }, [refreshSync, refreshRuns])

  useSSE(handleStatusUpdate, handleRecentUpdate, handleSyncUpdate)

  // Update page title and favicon with sync status
  useEffect(() => {
    const favicon = document.querySelector('link[rel="icon"]') as HTMLLinkElement | null
    const defaultFavicon = '/mail.svg'

    if (sync?.running && sync.operation) {
      // Update favicon to show push/pull arrow
      if (favicon) {
        favicon.href = sync.operation === 'push' ? '/push.svg' : '/pull.svg'
      }

      // Compact title: "3% 917/32979 g" (percentage first, no folder for *)
      const pct = sync.total && sync.completed !== undefined
        ? `${Math.round((sync.completed / sync.total) * 100)}%`
        : ''
      const progress = sync.total && sync.completed !== undefined
        ? `${sync.completed.toLocaleString()}/${sync.total.toLocaleString()}`
        : ''
      const account = sync.account || ''
      // Skip folder if it's "*" (all folders)
      const folder = sync.folder && sync.folder !== '*' ? sync.folder : ''
      const parts = [pct, progress, folder, account].filter(Boolean)
      document.title = parts.join(' ')
    } else {
      document.title = 'EML Admin'
      if (favicon) favicon.href = defaultFavicon
    }
    // Restore on unmount
    return () => {
      document.title = 'EML Admin'
      if (favicon) favicon.href = defaultFavicon
    }
  }, [sync?.running, sync?.operation, sync?.completed, sync?.total, sync?.folder, sync?.account])

  return (
    <>
      <div className="header-row">
        <h1>
          <span className="live-indicator" />
          EML Admin
        </h1>
        <Link to="/" className="browse-link">Back to Inbox</Link>
      </div>
      <FolderNav
        folders={folders}
        currentAccount={account}
        currentFolder={folder}
        onSelect={handleFolderSelect}
        showAll
        dropdownMode
      />
      <SyncStatusBar sync={sync} />
      <div className="card">
        <h2>Search</h2>
        <Search />
      </div>
      <div className="grid">
        <div className="card">
          <h2>Recent Sync Runs <Link to="/admin/syncs" className="view-all-link">View all</Link></h2>
          <SyncRunsList runs={runs} compact activeRunId={sync?.run_id} />
        </div>
        <div className="card">
          <h2>Folder Summary</h2>
          {folder === null ? (
            folderStats?.folders ? (
              <FolderStats
                folders={folderStats.folders}
                accountNames={folderStats.accounts || []}
                accounts={accounts}
              />
            ) : (
              <p className="muted">Loading folder stats...</p>
            )
          ) : (
            <UIDSummary status={status} />
          )}
        </div>
        <div className="card">
          <h2>Activity by Hour (last 24h)</h2>
          <Histogram data={histogramData} />
        </div>
        <div className="card">
          <h2>Recent Activity</h2>
          <RecentActivity pulls={pulls} />
        </div>
      </div>
      {lastUpdate && (
        <p className="last-update">
          Last updated: {lastUpdate.toLocaleTimeString()}
        </p>
      )}
    </>
  )
}
