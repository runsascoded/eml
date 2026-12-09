import { formatBytes } from '../format'
import type { Attachment } from '../types'

export interface AttachmentsProps {
  attachments: Attachment[]
  /** Where to open an attachment; falls back to `attachment.url`. No link when neither. */
  href?: (attachment: Attachment) => string | undefined
}

/** Attachment cards: a thumbnail for images (when there's a URL), the name and size. */
export function Attachments({ attachments, href }: AttachmentsProps) {
  if (attachments.length === 0) return null
  return (
    <ul className="eml-attachments">
      {attachments.map((a, i) => {
        const url = href?.(a) ?? a.url
        const thumb = a.thumbnailUrl ?? (url && a.contentType?.startsWith('image/') ? url : undefined)
        const content = (
          <>
            {thumb ? <img className="eml-attachment-thumb" src={thumb} alt="" loading="lazy" /> : <span className="eml-attachment-icon" aria-hidden>📄</span>}
            <span className="eml-attachment-info">
              <span className="eml-attachment-name">{a.name}</span>
              {a.size !== undefined && <span className="eml-attachment-size">{formatBytes(a.size)}</span>}
            </span>
          </>
        )
        return (
          <li key={i}>
            {url
              ? <a className="eml-attachment" href={url} target="_blank" rel="noopener noreferrer">{content}</a>
              : <span className="eml-attachment">{content}</span>}
          </li>
        )
      })}
    </ul>
  )
}
