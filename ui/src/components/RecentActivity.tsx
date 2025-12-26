import { useState, useMemo } from 'react'
import { Link } from 'react-router-dom'
import type { PullActivity } from '../types'
import './RecentActivity.scss'

type FilterType = 'all' | 'pushed' | 'skipped' | 'failed'

interface Props {
  pulls: PullActivity[]
}

export function RecentActivity({ pulls }: Props) {
  const [filter, setFilter] = useState<FilterType>('all')

  // Count by status
  const counts = useMemo(() => {
    const c = { pushed: 0, skipped: 0, failed: 0, other: 0 }
    for (const p of pulls) {
      if (p.status === 'pushed') c.pushed++
      else if (p.status === 'skipped') c.skipped++
      else if (p.status === 'failed') c.failed++
      else c.other++
    }
    return c
  }, [pulls])

  // Filter pulls
  const filtered = useMemo(() => {
    if (filter === 'all') return pulls
    return pulls.filter(p => p.status === filter)
  }, [pulls, filter])

  if (pulls.length === 0) {
    return <div className="recent-list empty">No recent activity</div>
  }

  const getBadgeClass = (status: string | null) => {
    switch (status) {
      case 'new':
      case 'fetched': return 'badge-new'
      case 'pushed': return 'badge-push'
      case 'skipped': return 'badge-skip'
      case 'failed': return 'badge-fail'
      default: return 'badge-new'
    }
  }

  const getBadgeText = (status: string | null) => {
    switch (status) {
      case 'new':
      case 'fetched': return 'NEW'
      case 'pushed': return 'PUSH'
      case 'skipped': return 'SKIP'
      case 'failed': return 'FAIL'
      default: return 'NEW'
    }
  }

  return (
    <div className="recent-activity">
      <div className="filter-bar">
        <button className={`filter-btn ${filter === 'all' ? 'active' : ''}`} onClick={() => setFilter('all')}>
          All ({pulls.length})
        </button>
        {counts.pushed > 0 && (
          <button className={`filter-btn pushed ${filter === 'pushed' ? 'active' : ''}`} onClick={() => setFilter('pushed')}>
            Pushed ({counts.pushed})
          </button>
        )}
        {counts.skipped > 0 && (
          <button className={`filter-btn skipped ${filter === 'skipped' ? 'active' : ''}`} onClick={() => setFilter('skipped')}>
            Skipped ({counts.skipped})
          </button>
        )}
        {counts.failed > 0 && (
          <button className={`filter-btn failed ${filter === 'failed' ? 'active' : ''}`} onClick={() => setFilter('failed')}>
            Failed ({counts.failed})
          </button>
        )}
      </div>
      <div className="recent-list">
      {filtered.map((p, i) => {
        const itemClass = `recent-item ${p.status || 'new'}`
        const subject = p.subject || '(no subject)'
        const subjectTrunc = subject.length > 60 ? subject.slice(0, 60) + '...' : subject
        const pulledAt = p.pulled_at.replace('T', ' ').slice(0, 19)
        const msgDate = p.msg_date ? p.msg_date.slice(0, 16).replace('T', ' ') : ''

        return (
          <div key={`${p.uid}-${i}`} className={itemClass}>
            <span className="recent-time">{pulledAt}</span>
            <span className={`recent-badge ${getBadgeClass(p.status)}`}>
              {getBadgeText(p.status)}
            </span>
            {msgDate && <span className="msg-date">{msgDate}</span>}
            <br />
            {p.path ? (
              <Link to={`/email/${p.path}`} className="subject-link">
                {subjectTrunc}
              </Link>
            ) : (
              <span className="subject-text">{subjectTrunc}</span>
            )}
          </div>
        )
      })}
      </div>
    </div>
  )
}
