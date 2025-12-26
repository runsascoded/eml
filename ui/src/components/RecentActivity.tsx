import { useState, useEffect, useCallback } from 'react'
import { Link } from 'react-router-dom'
import type { PullActivity } from '../types'
import './RecentActivity.scss'

type FilterType = 'all' | 'pushed' | 'skipped' | 'failed'

interface Props {
  account: string | null
  folder: string | null
}

const FILTER_KEY = 'recentActivityFilter'

export function RecentActivity({ account, folder }: Props) {
  const [filter, setFilter] = useState<FilterType>(() => {
    const saved = sessionStorage.getItem(FILTER_KEY)
    return (saved as FilterType) || 'all'
  })
  const [pulls, setPulls] = useState<PullActivity[]>([])

  // Toggle filter: click to select, click again to deselect back to 'all'
  const toggleFilter = (f: FilterType) => {
    setFilter(current => {
      const newFilter = current === f ? 'all' : f
      if (newFilter === 'all') {
        sessionStorage.removeItem(FILTER_KEY)
      } else {
        sessionStorage.setItem(FILTER_KEY, newFilter)
      }
      return newFilter
    })
  }

  // Fetch pulls for current filter
  const fetchPulls = useCallback(async () => {
    const params = new URLSearchParams()
    if (account) params.set('account', account)
    if (folder) params.set('folder', folder)
    if (filter !== 'all') params.set('status', filter)

    const res = await fetch(`/api/recent?${params}`)
    const data = await res.json()
    setPulls(data.pulls || [])
  }, [account, folder, filter])

  useEffect(() => {
    fetchPulls()
  }, [fetchPulls])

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

  if (pulls.length === 0 && filter === 'all') {
    return <div className="recent-list empty">No recent activity</div>
  }

  return (
    <div className="recent-activity">
      <div className="filter-bar">
        <button
          className={`filter-btn pushed ${filter === 'pushed' ? 'active' : ''}`}
          onClick={() => toggleFilter('pushed')}
        >
          Pushed
        </button>
        <button
          className={`filter-btn skipped ${filter === 'skipped' ? 'active' : ''}`}
          onClick={() => toggleFilter('skipped')}
        >
          Skipped
        </button>
        <button
          className={`filter-btn failed ${filter === 'failed' ? 'active' : ''}`}
          onClick={() => toggleFilter('failed')}
        >
          Failed
        </button>
      </div>
      <div className="recent-list">
      {pulls.length === 0 ? (
        <div className="empty">No {filter} messages</div>
      ) : (
        pulls.map((p, i) => {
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
        })
      )}
      </div>
    </div>
  )
}
