import { Tooltip } from '@mui/material'
import type { HistogramData, HistogramEntry } from '../types'
import './Histogram.scss'

interface Props {
  data: HistogramData | null
}

// Parse "YYYY-MM-DD HH:00" to Date
function parseHour(hour: string): Date {
  const [date, time] = hour.split(' ')
  const [y, m, d] = date.split('-').map(Number)
  const h = parseInt(time)
  return new Date(y, m - 1, d, h)
}

// Calculate hour difference between two hour strings
function hourDiff(a: string, b: string): number {
  const dateA = parseHour(a)
  const dateB = parseHour(b)
  return Math.abs(dateA.getTime() - dateB.getTime()) / (1000 * 60 * 60)
}

type RowItem = { type: 'data'; data: HistogramEntry } | { type: 'gap'; key: string }

export function Histogram({ data }: Props) {
  if (!data) {
    return <div className="histogram">Loading...</div>
  }

  // Filter out hours with no activity
  const activeData = data.data.filter(
    (d) => d.pulled + d.pushed + d.pull_skipped + d.push_skipped + d.failed > 0
  )

  if (activeData.length === 0) {
    return <div className="histogram empty">No activity in the last {data.hours} hours</div>
  }

  // Build rows with gap indicators where hours are not consecutive
  const rows: RowItem[] = []
  for (let i = 0; i < activeData.length; i++) {
    rows.push({ type: 'data', data: activeData[i] })
    // Check if there's a gap to the next item (data is sorted DESC)
    if (i < activeData.length - 1) {
      const gap = hourDiff(activeData[i].hour, activeData[i + 1].hour)
      if (gap > 1) {
        rows.push({ type: 'gap', key: `gap-${i}` })
      }
    }
  }

  const maxCount = Math.max(
    ...activeData.map((d) => d.pulled + d.pushed + d.pull_skipped + d.push_skipped + d.failed),
    1
  )
  const hasPulled = activeData.some((d) => d.pulled > 0)
  const hasPushed = activeData.some((d) => d.pushed > 0)
  const hasPullSkipped = activeData.some((d) => d.pull_skipped > 0)
  const hasPushSkipped = activeData.some((d) => d.push_skipped > 0)
  const hasFailures = activeData.some((d) => d.failed > 0)

  return (
    <div className="histogram">
      <div className="bar-legend">
        {hasPulled && (
          <div className="legend-item">
            <div className="legend-color pulled" />
            Pulled
          </div>
        )}
        {hasPushed && (
          <div className="legend-item">
            <div className="legend-color pushed" />
            Pushed
          </div>
        )}
        {hasPullSkipped && (
          <div className="legend-item">
            <div className="legend-color pull-skipped" />
            Skipped (pull)
          </div>
        )}
        {hasPushSkipped && (
          <div className="legend-item">
            <div className="legend-color push-skipped" />
            Skipped (push)
          </div>
        )}
        {hasFailures && (
          <div className="legend-item">
            <div className="legend-color failed" />
            Failed
          </div>
        )}
      </div>
      <div className="bar-chart">
        {rows.map((row) => {
          if (row.type === 'gap') {
            return (
              <div key={row.key} className="bar-row gap-row">
                <span className="bar-label">⋮</span>
                <span className="bar-value"></span>
                <div className="bar-container"></div>
              </div>
            )
          }
          const d = row.data
          const total = d.pulled + d.pushed + d.pull_skipped + d.push_skipped + d.failed
          const pulledPct = (d.pulled / maxCount) * 100
          const pushedPct = (d.pushed / maxCount) * 100
          const pullSkippedPct = (d.pull_skipped / maxCount) * 100
          const pushSkippedPct = (d.push_skipped / maxCount) * 100
          const failedPct = (d.failed / maxCount) * 100

          const tooltipParts: string[] = []
          if (d.pulled > 0) tooltipParts.push(`${d.pulled.toLocaleString()} pulled`)
          if (d.pushed > 0) tooltipParts.push(`${d.pushed.toLocaleString()} pushed`)
          if (d.pull_skipped > 0) tooltipParts.push(`${d.pull_skipped.toLocaleString()} skipped (pull)`)
          if (d.push_skipped > 0) tooltipParts.push(`${d.push_skipped.toLocaleString()} skipped (push)`)
          if (d.failed > 0) tooltipParts.push(`${d.failed.toLocaleString()} failed`)
          const tooltipText = tooltipParts.join(', ') || 'No activity'

          return (
            <div key={d.hour} className="bar-row">
              <span className="bar-label">{d.hour}</span>
              <span className="bar-value">{total.toLocaleString()}</span>
              <Tooltip title={tooltipText} followCursor>
                <div className="bar-container">
                  {d.pulled > 0 && (
                    <div className="bar bar-pulled" style={{ width: `${pulledPct}%` }} />
                  )}
                  {d.pushed > 0 && (
                    <div className="bar bar-pushed" style={{ width: `${pushedPct}%` }} />
                  )}
                  {d.pull_skipped > 0 && (
                    <div className="bar bar-pull-skipped" style={{ width: `${pullSkippedPct}%` }} />
                  )}
                  {d.push_skipped > 0 && (
                    <div className="bar bar-push-skipped" style={{ width: `${pushSkippedPct}%` }} />
                  )}
                  {d.failed > 0 && (
                    <div className="bar bar-failed" style={{ width: `${failedPct}%` }} />
                  )}
                </div>
              </Tooltip>
            </div>
          )
        })}
      </div>
    </div>
  )
}
