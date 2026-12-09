import type { CSSProperties } from 'react'
import { displayName, initials } from '../address'
import { avatarHue } from '../format'
import type { Address } from '../types'

/** A round avatar with the person's initials, colored by a hash of their address. */
export function Avatar({ address }: { address: Address }) {
  return (
    <span className="eml-avatar" style={{ '--eml-avatar-hue': avatarHue(address) } as CSSProperties} title={displayName(address)} aria-hidden>
      {initials(address)}
    </span>
  )
}
