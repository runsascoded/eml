import type { Account, FolderStat } from '../types'

interface FolderStatsProps {
  folders: FolderStat[]
  accountNames: string[]  // account names from API
  accounts?: Account[]    // full account details from /api/accounts
}

export function FolderStats({ folders, accountNames, accounts = [] }: FolderStatsProps) {
  const totalLocal = folders.reduce((sum, f) => sum + f.local, 0)

  // Calculate totals per account
  const accountTotals: Record<string, number> = {}
  for (const acctName of accountNames) {
    accountTotals[acctName] = folders.reduce((sum, f) => sum + (Number(f[acctName]) || 0), 0)
  }

  return (
    <div className="folder-stats">
      {accounts.length > 0 && (
        <div className="accounts-summary" style={{ marginBottom: '0.75rem', fontSize: '0.85rem' }}>
          {accounts.map(a => (
            <span key={a.name} style={{ marginRight: '1rem' }}>
              <strong>{a.name}</strong>
              <span className="muted" style={{ marginLeft: '0.25rem' }}>
                {a.type} · {a.mode}
              </span>
            </span>
          ))}
        </div>
      )}

      {folders.length === 0 ? (
        <p className="muted">No folder data available</p>
      ) : (
        <table className="folder-stats-table">
          <thead>
            <tr>
              <th>Folder</th>
              <th className="num">Local</th>
              {accountNames.map(acct => (
                <th key={acct} className="num">{acct}</th>
              ))}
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
