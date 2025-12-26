import type { SyncStatus, SyncFolderProgress, SyncWorkerStatus } from '../types'
import './SyncStatusBar.scss'

interface Props {
  sync: SyncStatus
}

function formatDuration(seconds: number): string {
  if (seconds < 0) return '--:--'
  const h = Math.floor(seconds / 3600)
  const m = Math.floor((seconds % 3600) / 60)
  const s = Math.floor(seconds % 60)
  if (h > 0) {
    return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
  }
  return `${m}:${String(s).padStart(2, '0')}`
}

function formatPct(done: number, total: number): string {
  if (total === 0) return '0'
  const pct = (done / total) * 100
  // Show 1 decimal for large totals (>= 1000)
  return total >= 1000 ? pct.toFixed(1) : Math.round(pct).toString()
}

function FolderProgressRow({ folder }: { folder: SyncFolderProgress }) {
  const pct = folder.total > 0 ? (folder.done / folder.total) * 100 : 0
  const pctStr = formatPct(folder.done, folder.total)
  const status = folder.status || (folder.active_workers > 0 ? 'active' : 'queued')

  // Three states: active (has workers), paused (had workers, none now), queued (never started)
  if (status === 'active') {
    return (
      <div className="folder-progress-row active">
        <div className="folder-info">
          <span className="folder-indicator">⋯</span>
          <span className="folder-name">{folder.folder}</span>
          <span className="worker-count">({folder.active_workers}w)</span>
        </div>
        <div className="folder-stats">
          {folder.done.toLocaleString()} / {folder.total.toLocaleString()} ({pctStr}%)
          {folder.pushed > 0 && <span className="pushed"> +{folder.pushed}</span>}
          {folder.skipped > 0 && <span className="skipped"> ↷{folder.skipped}</span>}
          {folder.failed > 0 && <span className="failed"> ✗{folder.failed}</span>}
        </div>
        <div className="folder-bar">
          <div className="folder-bar-fill" style={{ width: `${pct}%` }} />
        </div>
      </div>
    )
  }

  if (status === 'paused') {
    return (
      <div className="folder-progress-row paused">
        <div className="folder-info">
          <span className="folder-indicator">◦</span>
          <span className="folder-name">{folder.folder}</span>
        </div>
        <div className="folder-stats">
          {folder.done.toLocaleString()} / {folder.total.toLocaleString()} ({pctStr}%)
          {folder.pushed > 0 && <span className="pushed"> +{folder.pushed}</span>}
          {folder.skipped > 0 && <span className="skipped"> ↷{folder.skipped}</span>}
          {folder.failed > 0 && <span className="failed"> ✗{folder.failed}</span>}
        </div>
        <div className="folder-bar">
          <div className="folder-bar-fill" style={{ width: `${pct}%` }} />
        </div>
      </div>
    )
  }

  if (status === 'completed') {
    return (
      <div className="folder-progress-row completed">
        <div className="folder-info">
          <span className="folder-indicator">✓</span>
          <span className="folder-name">{folder.folder}</span>
        </div>
        <div className="folder-stats">
          {folder.pushed > 0 && <span className="pushed">{folder.pushed} pushed</span>}
          {folder.skipped > 0 && <span className="skipped"> {folder.skipped} skipped</span>}
          {folder.failed > 0 && <span className="failed"> {folder.failed} failed</span>}
          {folder.pushed === 0 && folder.skipped === 0 && folder.failed === 0 && <span className="muted">empty</span>}
        </div>
      </div>
    )
  }

  // Queued: never started - no progress bar, just message count
  return (
    <div className="folder-progress-row queued">
      <div className="folder-info">
        <span className="folder-indicator">○</span>
        <span className="folder-name">{folder.folder}</span>
      </div>
      <div className="folder-stats queued-stats">
        ... queued ({folder.total.toLocaleString()} msgs)
      </div>
    </div>
  )
}

function WorkerRow({ worker }: { worker: SyncWorkerStatus }) {
  const pct = worker.total > 0 ? (worker.progress / worker.total) * 100 : 0

  if (!worker.folder || worker.status === 'idle') {
    return (
      <div className="worker-row idle">
        <span className="worker-id">W{worker.id}</span>
        <span className="worker-status">idle</span>
      </div>
    )
  }

  return (
    <div className="worker-row active">
      <div className="worker-info">
        <span className="worker-id">W{worker.id}</span>
        <span className="worker-folder">{worker.folder}</span>
        <span className="worker-progress">{worker.progress}/{worker.total}</span>
      </div>
      <div className="worker-bar">
        <div className="worker-bar-fill" style={{ width: `${pct}%` }} />
      </div>
    </div>
  )
}

export function SyncStatusBar({ sync }: Props) {
  if (!sync.running) {
    return (
      <div className="sync-status sync-idle">
        ○ No sync running
      </div>
    )
  }

  const hasLiveProgress = sync.folders && sync.folders.length > 0

  // Calculate totals from live progress or use legacy fields
  const completed = sync.completed ?? 0
  const total = sync.total ?? 0
  const pushed = sync.pushed ?? 0
  const skipped = sync.skipped ?? 0
  const failed = sync.failed ?? 0
  const pct = total > 0 ? (completed / total) * 100 : 0
  const pctStr = formatPct(completed, total)

  // Build details string
  const details: string[] = []
  const fetchedLabel = sync.operation === 'push' ? 'pushed' : 'fetched'
  const fetched = sync.operation === 'push' ? pushed : completed - skipped - failed
  if (fetched > 0) details.push(`${fetched.toLocaleString()} ${fetchedLabel}`)
  if (skipped > 0) details.push(`${skipped.toLocaleString()} skipped`)
  if (failed > 0) details.push(`${failed.toLocaleString()} failed`)
  const detailsStr = details.length ? ` [${details.join(', ')}]` : ''

  // Elapsed time
  let elapsed = 0
  if (sync.started) {
    elapsed = (Date.now() - new Date(sync.started).getTime()) / 1000
  }

  // Rate and ETA
  const rate = sync.rate ?? 0
  const eta = sync.eta_seconds ?? -1

  return (
    <div className="sync-status sync-running">
      <div className="sync-header">
        <strong>● {sync.operation} in progress:</strong>{' '}
        {sync.account && sync.folder && <code>{sync.account}/{sync.folder}</code>}
        {' '}
        {completed.toLocaleString()} / {total.toLocaleString()} ({pctStr}%){detailsStr}
      </div>

      {(rate > 0 || elapsed > 0) && (
        <div className="sync-timing">
          <span className="elapsed">⏱ {formatDuration(elapsed)}</span>
          {rate > 0 && <span className="rate">{rate.toFixed(1)} msg/s</span>}
          {eta >= 0 && <span className="eta">ETA: {formatDuration(eta)}</span>}
        </div>
      )}

      <div className="progress-bar main-progress">
        <div className="progress-fill" style={{ width: `${pct}%` }} />
      </div>

      {hasLiveProgress && (
        <div className="live-progress">
          <div className="folders-section">
            <div className="section-header">Folders</div>
            {sync.folders!.map(folder => (
              <FolderProgressRow key={folder.folder} folder={folder} />
            ))}
          </div>

          {sync.workers && sync.workers.length > 0 && (
            <div className="workers-section">
              <div className="section-header">Workers</div>
              <div className="workers-grid">
                {sync.workers.map(worker => (
                  <WorkerRow key={worker.id} worker={worker} />
                ))}
              </div>
            </div>
          )}
        </div>
      )}

      {!hasLiveProgress && sync.current_subject && (
        <div className="current-subject">Current: {sync.current_subject}</div>
      )}
    </div>
  )
}
