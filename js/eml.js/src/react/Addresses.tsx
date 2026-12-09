import {
  FloatingPortal,
  autoUpdate,
  flip,
  offset,
  safePolygon,
  shift,
  useDismiss,
  useFloating,
  useFocus,
  useHover,
  useInteractions,
  useRole,
} from '@floating-ui/react'
import { useState, type MouseEvent } from 'react'
import { displayName } from '../address'
import type { Address } from '../types'

/** Write `text` to the clipboard; resolves whether it worked. */
async function copy(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text)
    return true
  } catch {
    return false
  }
}

export interface AddressChipProps {
  address: Address
  /** Show the address after the name. */
  full?: boolean
  dark?: boolean
}

/** A name (or `Name <addr>`), with a tooltip showing the full address and a copy button. */
export function AddressChip({ address, full, dark }: AddressChipProps) {
  const [open, setOpen] = useState(false)
  const [copied, setCopied] = useState(false)
  const { refs, floatingStyles, context } = useFloating({
    open,
    onOpenChange: setOpen,
    placement: 'bottom-start',
    middleware: [offset(6), flip(), shift({ padding: 8 })],
    whileElementsMounted: autoUpdate,
  })
  const { getReferenceProps, getFloatingProps } = useInteractions([
    useHover(context, { delay: { open: 200, close: 100 }, handleClose: safePolygon() }),
    useFocus(context, { visibleOnly: false }),
    useDismiss(context),
    useRole(context, { role: 'tooltip' }),
  ])
  const onCopy = async (e: MouseEvent) => {
    e.stopPropagation()
    if (address.addr && await copy(address.addr)) {
      setCopied(true)
      setTimeout(() => setCopied(false), 1500)
    }
  }
  const name = displayName(address)
  return (
    <>
      <span ref={refs.setReference} className="eml-address" tabIndex={0} {...getReferenceProps({ onClick: e => e.stopPropagation() })}>
        <span className="eml-address-name">{name}</span>
        {full && address.addr && address.name && <span className="eml-address-addr">{` <${address.addr}>`}</span>}
      </span>
      {open && (
        <FloatingPortal>
          <div ref={refs.setFloating} style={floatingStyles} className="eml-tooltip" data-eml-dark={dark || undefined} {...getFloatingProps()}>
            {address.name && <span className="eml-tooltip-name">{address.name}</span>}
            {address.addr && <span className="eml-tooltip-addr">{address.name ? `<${address.addr}>` : address.addr}</span>}
            {address.addr && (
              <button type="button" className="eml-tooltip-copy" aria-label={`Copy ${address.addr}`} onClick={onCopy}>
                {copied ? '✓' : '⧉'}
              </button>
            )}
          </div>
        </FloatingPortal>
      )}
    </>
  )
}

export interface AddressesProps {
  label: string
  addresses: Address[]
  full?: boolean
  dark?: boolean
}

/** A labeled row of recipients ("To", "Cc", …); renders nothing when empty. */
export function Addresses({ label, addresses, full, dark }: AddressesProps) {
  if (addresses.length === 0) return null
  return (
    <div className="eml-addresses" data-full={full || undefined}>
      <span className="eml-addresses-label">{label}</span>
      <span className="eml-addresses-list">
        {addresses.map((a, i) => (
          <span key={i} className="eml-addresses-item">
            <AddressChip address={a} full={full} dark={dark} />
            {i < addresses.length - 1 && ', '}
          </span>
        ))}
      </span>
    </div>
  )
}
