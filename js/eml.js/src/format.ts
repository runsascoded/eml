import { displayName } from './address'
import type { Address } from './types'

/** Human-readable byte count: `512 B`, `1.5 KB`, `2.3 MB`, `1.1 GB`. */
export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  const units = ['KB', 'MB', 'GB', 'TB']
  let n = bytes / 1024
  let i = 0
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i++ }
  return `${n.toFixed(1)} ${units[i]}`
}

/** A stable hue (0–359) for a person's avatar, from their address (else name). */
export function avatarHue(a: Address): number {
  const key = (a.addr ?? a.name ?? '').toLowerCase()
  let h = 0
  for (const c of key) h = (h * 31 + c.codePointAt(0)!) >>> 0
  return h % 360
}

/** A first name for compact lists ("Pat, Sam, Jo"): the name's first word, else the address's local part. */
export function shortName(a: Address): string {
  const name = a.name?.trim()
  if (name) return name.split(/\s+/)[0].replace(/^["']|[,"']$/g, '')
  return a.addr?.split('@')[0] ?? displayName(a)
}
