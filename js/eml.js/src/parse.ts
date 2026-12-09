/**
 * `.eml` → a wire-format `Message`, via postal-mime (runs in browsers, Node and Cloudflare Workers). The twin of eml's
 * Python `eml.message.parse_message`; `fixtures/eml/` holds the two equal. Content is as sent. Two interpretations, both
 * as mail clients make them: a Google Groups "'X' via Group" sender is replaced by the original sender
 * (`X-Original-From`, else `X-Original-Sender`), and a missing `Date` falls back to the first `Received` timestamp.
 */
import PostalMime, { addressParser, type Address as PmAddress, type RawEmail } from 'postal-mime'
import type { Address, Attachment, Message } from './types'

export type { RawEmail } from 'postal-mime'

export interface ParseOptions {
  /** The host's id for the message. */
  id: string
  /** `sentAt` when the message has neither `Date` nor `Received` (default: the epoch). */
  fallbackDate?: string
}

const MSG_ID_RE = /<[^<>\s]+>/g
const VIA_RE = /^'?(.*?)'? via .+$/
const CID_RE = /cid:([^"'\s>)]+)/gi
const EPOCH = '1970-01-01T00:00:00Z'

const isGroup = (addr: string | null | undefined) => !!addr && addr.toLowerCase().endsWith('@googlegroups.com')

function addresses(list: PmAddress[] | undefined): Address[] {
  return (list ?? [])
    .flatMap(a => a.group ?? [a])
    .map(a => ({ name: a.name || null, addr: a.address || null }))
    .filter(a => a.name || a.addr)
}

/** An RFC 5322 date → `YYYY-MM-DDTHH:MM:SSZ`, or null. */
function isoUtc(value: string | undefined): string | null {
  if (!value) return null
  const d = new Date(value.trim())
  return isNaN(d.getTime()) ? null : d.toISOString().replace(/\.\d{3}Z$/, 'Z')
}

const body = (s: string | undefined) => s === undefined ? null : s.replace(/\r\n/g, '\n').trimEnd()

const byteLength = (content: ArrayBuffer | Uint8Array | string) =>
  typeof content === 'string' ? new TextEncoder().encode(content).byteLength : content.byteLength

export async function parseEml(raw: RawEmail, { id, fallbackDate }: ParseOptions): Promise<Message> {
  const email = await PostalMime.parse(raw, { attachmentEncoding: 'arraybuffer' })
  const header = (key: string) => email.headers.find(h => h.key === key)?.value

  let from: Address = addresses(email.from ? [email.from] : [])[0] ?? { name: null, addr: null }
  const via = VIA_RE.exec(from.name ?? '')
  if (via || isGroup(from.addr)) {
    const originalHeader = header('x-original-from')
    const original = originalHeader ? addresses(addressParser(originalHeader))[0] : undefined
    const alt = header('x-original-sender')?.trim()
    if (original?.addr && !isGroup(original.addr)) from = original
    else if (isGroup(from.addr) && alt && !isGroup(alt)) from = { name: via ? via[1] : from.name, addr: alt }
  }

  const received = header('received')
  const sentAt = isoUtc(header('date')) ?? isoUtc(received?.split(';').pop()) ?? fallbackDate ?? EPOCH
  const html = body(email.html)
  const referenced = new Set([...(html ?? '').matchAll(CID_RE)].map(m => m[1]))
  const attachments: Attachment[] = email.attachments
    .filter(a => a.filename)
    .map(a => {
      const att: Attachment = { name: a.filename!, size: byteLength(a.content), contentType: a.mimeType }
      const cid = a.contentId?.trim().replace(/^<|>$/g, '')
      if (cid) {
        att.contentId = cid
        if (referenced.has(cid)) att.inline = true
      }
      return att
    })

  const messageId = header('message-id')?.trim()
  const bcc = addresses(email.bcc)
  const inReplyTo = header('in-reply-to')?.trim()
  const references = header('references')?.match(MSG_ID_RE)
  return {
    id,
    ...(messageId ? { messageId } : {}),
    sentAt,
    from,
    to: addresses(email.to),
    cc: addresses(email.cc),
    ...(bcc.length ? { bcc } : {}),
    subject: header('subject') === undefined ? null : (email.subject ?? '').replace(/\s*\r?\n\s+/g, ' ').trim(),
    html,
    text: body(email.text),
    attachments,
    ...(inReplyTo ? { inReplyTo: inReplyTo.match(MSG_ID_RE)?.[0] ?? inReplyTo } : {}),
    ...(references?.length ? { references: [...references] } : {}),
  }
}
