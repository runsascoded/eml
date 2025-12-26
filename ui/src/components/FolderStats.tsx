import type { Account, FolderStat } from '../types'

interface FolderStatsProps {
  folders: FolderStat[]
  accountNames: string[]  // account names from API
  accounts?: Account[]    // full account details from /api/accounts
}

// Arrow icons matching favicon style
const PullArrow = () => (
  <svg width="12" height="12" viewBox="0 0 24 24" style={{ marginLeft: '4px', verticalAlign: 'middle' }}>
    <path d="M12 4 L12 16 M6 10 L12 16 L18 10" stroke="#3b82f6" strokeWidth="3" strokeLinecap="round" strokeLinejoin="round" fill="none"/>
  </svg>
)

const PushArrow = () => (
  <svg width="12" height="12" viewBox="0 0 24 24" style={{ marginLeft: '4px', verticalAlign: 'middle' }}>
    <path d="M12 20 L12 8 M6 14 L12 8 L18 14" stroke="#22c55e" strokeWidth="3" strokeLinecap="round" strokeLinejoin="round" fill="none"/>
  </svg>
)

export function FolderStats({ folders, accountNames, accounts = [] }: FolderStatsProps) {
  const totalLocal = folders.reduce((sum, f) => sum + f.local, 0)

  // Calculate totals per account
  const accountTotals: Record<string, number> = {}
  for (const acctName of accountNames) {
    accountTotals[acctName] = folders.reduce((sum, f) => sum + (Number(f[acctName]) || 0), 0)
  }

  // Get account mode for arrow icon
  const getAccountMode = (name: string) => accounts.find(a => a.name === name)?.mode

  return (
    <div className="folder-stats">
      {folders.length === 0 ? (
        <p className="muted">No folder data available</p>
      ) : (
        <table className="folder-stats-table">
          <thead>
            <tr>
              <th>Folder</th>
              <th className="num">Local</th>
              {accountNames.map(acct => {
                const mode = getAccountMode(acct)
                return (
                  <th key={acct} className="num">
                    {acct}
                    {mode === 'pull' || mode === 'both' ? <PullArrow /> : null}
                    {mode === 'push' || mode === 'both' ? <PushArrow /> : null}
                  </th>
                )
              })}
            </tr>
          </thead>
          <tbody>
            {folders.slice(0, 15).map(f => (
              <tr key={f.folder}>
                <td title={f.folder}>{f.folder.length > 20 ? f.folder.slice(0, 20) + '…' : f.folder}</td>
                <td className="num">{f.local > 0 ? f.local.toLocaleString() : '-'}</td>
                {accountNames.map(acct => {
                  const val = Number(f[acct]) || 0
                  return <td key={acct} className="num">{val > 0 ? val.toLocaleString() : '-'}</td>
                })}
              </tr>
            ))}
            {folders.length > 15 && (
              <tr className="more-row">
                <td colSpan={2 + accountNames.length}>
                  … and {folders.length - 15} more folders
                </td>
              </tr>
            )}
          </tbody>
          <tfoot>
            <tr>
              <td><strong>Total</strong></td>
              <td className="num"><strong>{totalLocal.toLocaleString()}</strong></td>
              {accountNames.map(acct => (
                <td key={acct} className="num">
                  <strong>{accountTotals[acct] > 0 ? accountTotals[acct].toLocaleString() : '-'}</strong>
                </td>
              ))}
            </tr>
          </tfoot>
        </table>
      )}
    </div>
  )
}
