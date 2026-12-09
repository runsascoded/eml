import type { Address } from './types'

/** What to call a sender or recipient: their name, else their address. */
export function displayName(a: Address): string {
  return a.name?.trim() || a.addr?.trim() || '(unknown)'
}

/** `Name <addr>`, or whichever part is present. */
export function formatAddress(a: Address): string {
  const name = a.name?.trim()
  const addr = a.addr?.trim()
  return name && addr ? `${name} <${addr}>` : name || addr || ''
}

/** One or two letters for an avatar: first and last name initials, else the first two letters of the name or address. */
export function initials(a: Address): string {
  const base = a.name?.trim() || a.addr?.split('@')[0]?.trim() || ''
  const words = base.split(/\s+/).filter(w => /\p{L}/u.test(w))
  if (words.length >= 2) return (first(words[0]) + first(words[words.length - 1])).toUpperCase()
  return [...(words[0] ?? base)].filter(c => /[\p{L}\p{N}]/u.test(c)).slice(0, 2).join('').toUpperCase() || '?'
}

const first = (word: string) => [...word].find(c => /\p{L}/u.test(c)) ?? ''

/** Split an address header at commas outside quotes and angle brackets. */
function splitList(header: string): string[] {
  const parts: string[] = []
  let cur = ''
  let quoted = false
  let angled = false
  for (let i = 0; i < header.length; i++) {
    const c = header[i]
    if (quoted && c === '\\') { cur += c + (header[++i] ?? ''); continue }
    if (c === '"') quoted = !quoted
    else if (!quoted && c === '<') angled = true
    else if (!quoted && c === '>') angled = false
    else if (!quoted && !angled && c === ',') { parts.push(cur); cur = ''; continue }
    cur += c
  }
  return [...parts, cur].map(p => p.trim()).filter(Boolean)
}

const NAMED_RE = /^(?:"((?:[^"\\]|\\.)*)"|([^<]*?))\s*<([^<>]*)>$/

/** An address header (`To`, `Cc`, …) → addresses, for hosts that only have header strings. Quoted names may hold commas. */
export function parseAddressList(header: string | null | undefined): Address[] {
  if (!header) return []
  return splitList(header).map(part => {
    const m = part.match(NAMED_RE)
    if (!m) return { name: null, addr: part }
    const [, quoted, bare, addr] = m
    const name = (quoted?.replace(/\\(.)/g, '$1') ?? bare ?? '').trim()
    return { name: name || null, addr: addr.trim() || null }
  })
}
