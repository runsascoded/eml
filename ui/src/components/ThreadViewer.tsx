import { useState, useCallback, useMemo, useRef, useEffect } from 'react'
import { useParams, Link } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { useUrlParam, type Param } from '@rdub/use-url-params'
import Tooltip from '@mui/material/Tooltip'
import type { ThreadResponse, ThreadMessage, EmailData } from '../types'
import { useTheme } from '../theme'
import './ThreadViewer.scss'

// API fetch functions
async function fetchThread(threadId: string): Promise<ThreadResponse> {
  // Detect if this is a message_id (contains @ or angle brackets) vs a slug
  // Note: URL might already be encoded (%3C = <, %40 = @)
  const decoded = decodeURIComponent(threadId)
  const isMessageId = decoded.includes('@') || decoded.startsWith('<')
  const endpoint = isMessageId
    ? `/api/thread/${encodeURIComponent(decoded)}`
    : `/api/thread-by-slug/${threadId}`
  const res = await fetch(endpoint)
  const data = await res.json()
  if (data.error) throw new Error(data.error)
  return data
}

async function fetchEmailContent(localPath: string): Promise<EmailData> {
  const res = await fetch(`/api/email/${localPath}`)
  const data = await res.json()
  if (data.error) throw new Error(data.error)
  return data
}

// URL param for expanded message indices (space-separated, encodes as + in URL)
// Special value: -1 means "last message" (computed after thread loads)
// Empty string "" means "none expanded" (all collapsed)
const makeExpandedParam = (messageCount: number): Param<number[]> => ({
  encode: (indices) => {
    if (indices.length === 0) return '' // Empty string = none expanded
    if (indices.length === 1 && indices[0] === -1) return undefined // Default state (last msg)
    if (indices.length === 1 && indices[0] === messageCount - 1) return undefined
    return indices.join(' ') // Space encodes as + in URL
  },
  decode: (encoded) => {
    if (encoded === undefined) return [-1] // No param = default to last message
    if (encoded === '') return [] // Empty string = none expanded
    return encoded.split(' ').map(s => parseInt(s, 10)).filter(n => !isNaN(n))
  },
})

// Sandboxed iframe component for rendering email HTML with quote folding
function SandboxedEmailHtml({ html, isDark }: { html: string; isDark: boolean }) {
  const iframeRef = useRef<HTMLIFrameElement>(null)
  const [height, setHeight] = useState(400)

  useEffect(() => {
    const iframe = iframeRef.current
    if (!iframe) return

    const updateHeight = () => {
      try {
        const doc = iframe.contentDocument || iframe.contentWindow?.document
        if (doc?.body) {
          const newHeight = doc.body.scrollHeight
          if (newHeight > 0) {
            setHeight(newHeight + 20) // Add padding
          }
        }
      } catch {
        // Cross-origin issues shouldn't happen with srcdoc
      }
    }

    iframe.onload = updateHeight
    // Also check after images load
    const checkInterval = setInterval(updateHeight, 500)
    setTimeout(() => clearInterval(checkInterval), 5000)

    // Listen for resize messages from iframe (quote toggle)
    const handleMessage = (e: MessageEvent) => {
      if (e.data?.type === 'resize') {
        updateHeight()
      }
    }
    window.addEventListener('message', handleMessage)

    return () => {
      clearInterval(checkInterval)
      window.removeEventListener('message', handleMessage)
    }
  }, [html, isDark])

  // Theme-adaptive styles for email content
  const bgColor = isDark ? '#333333' : '#ffffff'
  const textColor = isDark ? '#ffffff' : '#1f2328'
  const linkColor = isDark ? '#6cb6ff' : '#0969da'
  const mutedColor = isDark ? '#888888' : '#666666'
  const borderColor = isDark ? '#555555' : '#dddddd'

  // Wrap HTML with base styles and quote-folding script
  const wrappedHtml = `
    <!DOCTYPE html>
    <html>
    <head>
      <meta charset="utf-8">
      <style>
        html, body {
          margin: 0;
          padding: 8px;
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
          font-size: 16px;
          line-height: 1.6;
          background: ${bgColor};
          color: ${textColor};
        }
        img { max-width: 100%; height: auto; }
        a { color: ${linkColor}; }
        /* Quote folding styles */
        .quote-wrapper { margin: 8px 0; }
        .quote-toggle {
          display: inline-block;
          padding: 4px 10px;
          font-size: 12px;
          color: ${mutedColor};
          background: transparent;
          border: 1px solid ${borderColor};
          border-radius: 4px;
          cursor: pointer;
          margin-bottom: 4px;
        }
        .quote-toggle:hover { background: ${isDark ? '#444' : '#f5f5f5'}; }
        .quote-content.collapsed { display: none; }
        .quote-content {
          padding-left: 12px;
          border-left: 3px solid ${borderColor};
          color: ${mutedColor};
        }
        blockquote, .gmail_quote {
          margin: 8px 0;
          padding-left: 12px;
          border-left: 3px solid ${borderColor};
          color: ${mutedColor};
        }
        /* Force text colors in dark mode to override inline styles */
        ${isDark ? `
        *, *::before, *::after {
          color: ${textColor} !important;
          border-color: #666 !important;
        }
        a, a * { color: ${linkColor} !important; }
        table, tr, td, th, div, span, p {
          background-color: transparent !important;
        }
        blockquote, blockquote *, .gmail_quote, .gmail_quote * {
          color: ${mutedColor} !important;
        }
        ` : ''}
      </style>
    </head>
    <body>${html}</body>
    <script>
      (function() {
        // Find and wrap blockquotes with toggle buttons
        function wrapQuotes() {
          const quotes = document.querySelectorAll('blockquote, .gmail_quote');
          quotes.forEach((quote, i) => {
            // Skip if already wrapped
            if (quote.parentElement?.classList?.contains('quote-wrapper')) return;
            // Skip nested quotes
            if (quote.closest('.quote-wrapper')) return;

            const wrapper = document.createElement('div');
            wrapper.className = 'quote-wrapper';

            const toggle = document.createElement('button');
            toggle.className = 'quote-toggle';
            toggle.textContent = '••• Show quoted text';
            toggle.onclick = function(e) {
              e.preventDefault();
              const content = wrapper.querySelector('.quote-content');
              if (content.classList.contains('collapsed')) {
                content.classList.remove('collapsed');
                toggle.textContent = '••• Hide quoted text';
              } else {
                content.classList.add('collapsed');
                toggle.textContent = '••• Show quoted text';
              }
              // Notify parent of height change
              window.parent.postMessage({ type: 'resize' }, '*');
            };

            const content = document.createElement('div');
            content.className = 'quote-content collapsed';

            quote.parentNode.insertBefore(wrapper, quote);
            wrapper.appendChild(toggle);
            content.appendChild(quote);
            wrapper.appendChild(content);
          });
        }

        // Also detect "On ... wrote:" patterns and yahoo_quoted elements
        function wrapWrotePatterns() {
          // Find elements with yahoo_quoted in id (Yahoo Mail quotes)
          const yahooQuotes = document.querySelectorAll('[id*="yahoo_quoted"]');
          yahooQuotes.forEach((quote) => {
            if (quote.parentElement?.classList?.contains('quote-wrapper')) return;
            if (quote.closest('.quote-wrapper')) return;

            const wrapper = document.createElement('div');
            wrapper.className = 'quote-wrapper';

            const toggle = document.createElement('button');
            toggle.className = 'quote-toggle';
            toggle.textContent = '••• Show quoted text';
            toggle.onclick = function(e) {
              e.preventDefault();
              const content = wrapper.querySelector('.quote-content');
              if (content.classList.contains('collapsed')) {
                content.classList.remove('collapsed');
                toggle.textContent = '••• Hide quoted text';
              } else {
                content.classList.add('collapsed');
                toggle.textContent = '••• Show quoted text';
              }
              window.parent.postMessage({ type: 'resize' }, '*');
            };

            const content = document.createElement('div');
            content.className = 'quote-content collapsed';

            quote.parentNode.insertBefore(wrapper, quote);
            wrapper.appendChild(toggle);
            content.appendChild(quote);
            wrapper.appendChild(content);
          });

          // Also find "On ... wrote:" text patterns not in yahoo_quoted
          if (yahooQuotes.length === 0) {
            const allDivs = document.querySelectorAll('div');
            for (const div of allDivs) {
              if (div.closest('.quote-wrapper')) continue;
              const text = div.textContent || '';
              if (/On\\s+.{10,100}\\s+wrote:\\s*$/.test(text.trim()) && div.children.length === 0) {
                // Found attribution line - wrap it and all following siblings
                const parent = div.parentElement;
                if (!parent) continue;

                const wrapper = document.createElement('div');
                wrapper.className = 'quote-wrapper';

                const toggle = document.createElement('button');
                toggle.className = 'quote-toggle';
                toggle.textContent = '••• Show quoted text';
                toggle.onclick = function(e) {
                  e.preventDefault();
                  const content = wrapper.querySelector('.quote-content');
                  if (content.classList.contains('collapsed')) {
                    content.classList.remove('collapsed');
                    toggle.textContent = '••• Hide quoted text';
                  } else {
                    content.classList.add('collapsed');
                    toggle.textContent = '••• Show quoted text';
                  }
                  window.parent.postMessage({ type: 'resize' }, '*');
                };

                const content = document.createElement('div');
                content.className = 'quote-content collapsed';

                // Move this div and all following siblings into content
                const siblings = [];
                let sibling = div;
                while (sibling) {
                  siblings.push(sibling);
                  sibling = sibling.nextElementSibling;
                }

                parent.insertBefore(wrapper, div);
                wrapper.appendChild(toggle);
                siblings.forEach(s => content.appendChild(s));
                wrapper.appendChild(content);
                break;
              }
            }
          }
        }

        // DOM is already parsed since script is after body content
        wrapQuotes();
        wrapWrotePatterns();
      })();
    </script>
    </html>
  `

  return (
    <iframe
      ref={iframeRef}
      srcDoc={wrappedHtml}
      sandbox="allow-same-origin allow-scripts"
      style={{
        width: '100%',
        height: `${height}px`,
        border: 'none',
        borderRadius: '4px',
      }}
      title="Email content"
    />
  )
}

// Component to render email body with quote folding
function EmailBodyWithQuotes({ html, plain, isDark }: { html?: string; plain?: string; isDark: boolean }) {
  const [quotesExpanded, setQuotesExpanded] = useState(false)

  if (html) {
    // Use sandboxed iframe for HTML emails to prevent style leakage
    return <SandboxedEmailHtml html={html} isDark={isDark} />
  }

  if (plain) {
    // Parse plain text to separate main content from quoted text
    const lines = plain.split('\n')
    const mainLines: string[] = []
    const quotedLines: string[] = []
    let inQuotedSection = false

    for (const line of lines) {
      const trimmed = line.trim()
      // Detect start of quoted section
      if (!inQuotedSection && /^On\s+.{10,80}\s+wrote:\s*$/i.test(trimmed)) {
        inQuotedSection = true
        quotedLines.push(line)
        continue
      }
      // Lines starting with > are quoted
      if (trimmed.startsWith('>')) {
        inQuotedSection = true
        quotedLines.push(line)
        continue
      }
      // If we're in quoted section and hit non-quoted line, stay in quoted
      // (email chains often have attribution lines without >)
      if (inQuotedSection) {
        quotedLines.push(line)
      } else {
        mainLines.push(line)
      }
    }

    const hasQuotes = quotedLines.length > 0

    return (
      <div className="plain-text-body">
        <pre>{mainLines.join('\n')}</pre>
        {hasQuotes && (
          <div className="quoted-section">
            <button
              className="quote-toggle-btn"
              onClick={() => setQuotesExpanded(!quotesExpanded)}
            >
              {quotesExpanded ? '••• Hide quoted text' : '••• Show quoted text'}
            </button>
            {quotesExpanded && (
              <pre className="quoted-text">{quotedLines.join('\n')}</pre>
            )}
          </div>
        )}
      </div>
    )
  }

  return null
}

// Parse email address string into name and email parts
interface ParsedAddress {
  name: string
  email: string
  full: string
}

function parseAddresses(addressStr: string | null | undefined): ParsedAddress[] {
  if (!addressStr) return []
  const addresses: ParsedAddress[] = []
  const regex = /(?:"([^"]+)"|([^<,]+))?\s*<?([^>,\s]+@[^>,\s]+)>?/g
  let match
  while ((match = regex.exec(addressStr)) !== null) {
    const quotedName = match[1]
    const unquotedName = match[2]
    const email = match[3]
    const name = (quotedName || unquotedName || '').trim()
    addresses.push({
      name: name || email.split('@')[0],
      email,
      full: name ? `${name} <${email}>` : email,
    })
  }
  return addresses
}

// Single address chip with hover tooltip
function AddressChip({ addr, showEmail, isLast }: {
  addr: ParsedAddress
  showEmail: boolean
  isLast: boolean
}) {
  const [copied, setCopied] = useState(false)

  const handleCopy = async (e: React.MouseEvent) => {
    e.stopPropagation()
    e.preventDefault()
    await navigator.clipboard.writeText(addr.email)
    setCopied(true)
    setTimeout(() => setCopied(false), 1500)
  }

  const tooltipSx = {
    bgcolor: 'var(--bg-secondary)',
    color: 'var(--text-primary)',
    border: '1px solid var(--border-color)',
    boxShadow: '0 4px 12px rgba(0,0,0,0.3)',
    fontSize: '0.85rem',
    padding: '6px 10px',
    maxWidth: 'none',
    '& .MuiTooltip-arrow': {
      color: 'var(--bg-secondary)',
      '&::before': {
        border: '1px solid var(--border-color)',
      },
    },
  }

  return (
    <Tooltip
      title={
        <span
          className="address-tooltip"
          onClick={(e) => e.stopPropagation()}
          onMouseDown={(e) => e.stopPropagation()}
        >
          <span className="tooltip-name">{addr.name}</span>
          <span className="tooltip-email">&lt;{addr.email}&gt;</span>
          <button
            className="tooltip-copy"
            onClick={handleCopy}
            onMouseDown={(e) => e.stopPropagation()}
          >
            {copied ? '✓' : '⧉'}
          </button>
        </span>
      }
      arrow
      placement="bottom"
      enterDelay={200}
      leaveDelay={100}
      slotProps={{
        tooltip: { sx: tooltipSx },
        popper: {
          modifiers: [{ name: 'preventOverflow', options: { boundary: 'viewport' } }],
          sx: { pointerEvents: 'auto' },
        },
      }}
    >
      <span
        className={showEmail ? 'address-item' : 'address-chip'}
        onClick={(e) => e.stopPropagation()}
      >
        <span className="name">{addr.name}</span>
        {showEmail && <span className="email">&lt;{addr.email}&gt;</span>}
        {!isLast && (showEmail ? ',' : ', ')}
      </span>
    </Tooltip>
  )
}

// Superhuman-style recipients display with tooltips and copy
function RecipientsRow({ label, addresses, expanded, onToggle }: {
  label: string
  addresses: ParsedAddress[]
  expanded: boolean
  onToggle: () => void
}) {
  if (addresses.length === 0) return null

  if (expanded) {
    return (
      <div className="recipients-row expanded" onClick={onToggle}>
        <span className="label">{label}</span>
        <div className="addresses-expanded">
          {addresses.map((addr, i) => (
            <AddressChip
              key={i}
              addr={addr}
              showEmail={true}
              isLast={i === addresses.length - 1}
            />
          ))}
        </div>
      </div>
    )
  }

  return (
    <div className="recipients-row collapsed" onClick={onToggle}>
      <span className="label">{label}</span>
      <div className="addresses-collapsed">
        {addresses.map((addr, i) => (
          <AddressChip
            key={i}
            addr={addr}
            showEmail={false}
            isLast={i === addresses.length - 1}
          />
        ))}
      </div>
    </div>
  )
}

// Message meta with Superhuman-style recipients
function MessageMeta({ from, to, cc, date, uiStyle }: {
  from: string | null | undefined
  to: string | null | undefined
  cc: string | null | undefined
  date: string
  uiStyle: string
}) {
  const [expanded, setExpanded] = useState(false)

  const fromAddrs = parseAddresses(from)
  const toAddrs = parseAddresses(to)
  const ccAddrs = parseAddresses(cc)

  if (uiStyle === 'superhuman') {
    return (
      <div className="message-meta superhuman-meta">
        <RecipientsRow label="From" addresses={fromAddrs} expanded={expanded} onToggle={() => setExpanded(!expanded)} />
        <RecipientsRow label="To" addresses={toAddrs} expanded={expanded} onToggle={() => setExpanded(!expanded)} />
        {ccAddrs.length > 0 && (
          <RecipientsRow label="Cc" addresses={ccAddrs} expanded={expanded} onToggle={() => setExpanded(!expanded)} />
        )}
        <div className="date-row">
          <span className="date-value">{date}</span>
          {!expanded && (toAddrs.length + ccAddrs.length > 3) && (
            <button className="expand-btn" onClick={() => setExpanded(true)}>×</button>
          )}
        </div>
      </div>
    )
  }

  return (
    <div className="message-meta">
      <div><strong>From:</strong> {from}</div>
      <div><strong>To:</strong> {to}</div>
      {cc && <div><strong>Cc:</strong> {cc}</div>}
      <div><strong>Date:</strong> {date}</div>
    </div>
  )
}

// Individual message card component with its own content query
function MessageCard({
  msg,
  idx,
  isExpanded,
  onToggle,
  uiStyle,
  isDark,
}: {
  msg: ThreadMessage
  idx: number
  isExpanded: boolean
  onToggle: () => void
  uiStyle: string
  isDark: boolean
}) {
  // Fetch email content when expanded and has local_path
  const { data: emailData, isLoading, error } = useQuery({
    queryKey: ['email', msg.local_path],
    queryFn: () => fetchEmailContent(msg.local_path!),
    enabled: isExpanded && !!msg.local_path,
    staleTime: Infinity, // Email content never changes
  })

  const getInitials = (addr: string) => {
    if (!addr) return '?'
    const match = addr.match(/^([^<@]+)/)
    if (match) {
      const name = match[1].trim()
      const parts = name.split(/\s+/)
      if (parts.length >= 2) {
        return (parts[0][0] + parts[parts.length - 1][0]).toUpperCase()
      }
      return name.slice(0, 2).toUpperCase()
    }
    return addr.slice(0, 2).toUpperCase()
  }

  const formatDate = (dateStr: string | null) => {
    if (!dateStr) return ''
    const date = new Date(dateStr)
    return date.toLocaleString([], {
      month: 'short',
      day: 'numeric',
      year: 'numeric',
      hour: 'numeric',
      minute: '2-digit',
    })
  }

  const formatRelativeDate = (dateStr: string | null) => {
    if (!dateStr) return ''
    const date = new Date(dateStr)
    const now = new Date()
    const diffMs = now.getTime() - date.getTime()
    const diffDays = Math.floor(diffMs / (1000 * 60 * 60 * 24))

    if (diffDays === 0) {
      return date.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })
    } else if (diffDays === 1) {
      return 'Yesterday'
    } else if (diffDays < 7) {
      return date.toLocaleDateString([], { weekday: 'short' })
    } else {
      return date.toLocaleDateString([], { month: 'short', day: 'numeric' })
    }
  }

  const getSenderName = (addr: string | null) => {
    if (!addr) return 'Unknown'
    const match = addr.match(/^([^<]+)</)
    if (match) return match[1].trim()
    return addr.split('@')[0]
  }

  const formatFileSize = (bytes: number) => {
    if (bytes < 1024) return `${bytes} B`
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`
    return `${(bytes / (1024 * 1024)).toFixed(1)} MB`
  }

  return (
    <div
      data-msg-idx={idx}
      className={`message-card ${isExpanded ? 'expanded' : 'collapsed'}`}
    >
      <div className="message-header" onClick={onToggle}>
        <div className="avatar">{getInitials(msg.from_addr || '')}</div>
        <div className="sender-info">
          <span className="sender-name">{getSenderName(msg.from_addr)}</span>
          {!isExpanded && (
            <span className="snippet">
              {msg.snippet || msg.subject || '(no subject)'}
            </span>
          )}
        </div>
        {!isExpanded && (msg.attachment_count ?? 0) > 0 && (
          <span className="attachment-indicator" title={`${msg.attachment_count} attachment${msg.attachment_count! > 1 ? 's' : ''}`}>
            📎
          </span>
        )}
        <span className="date">{formatRelativeDate(msg.msg_date)}</span>
      </div>

      {isExpanded && (
        <div className="message-content">
          {isLoading && <div className="loading">Loading...</div>}
          {error && <div className="error">{error instanceof Error ? error.message : 'Failed to load'}</div>}
          {emailData && (
            <>
              <MessageMeta
                from={emailData.headers.from}
                to={emailData.headers.to}
                cc={emailData.headers.cc}
                date={formatDate(msg.msg_date)}
                uiStyle={uiStyle}
              />
              <div className="message-body">
                <EmailBodyWithQuotes
                  html={emailData.body_html}
                  plain={emailData.body_plain}
                  isDark={isDark}
                />
              </div>
              {emailData.attachments.length > 0 && (
                <div className="attachments">
                  <div className="attachments-header">
                    <span className="attachments-icon">📎</span>
                    <span className="attachments-count">
                      {emailData.attachments.length} attachment{emailData.attachments.length > 1 ? 's' : ''}
                    </span>
                  </div>
                  <div className="attachments-list">
                    {emailData.attachments.map((att, i) => {
                      const isImage = att.content_type.startsWith('image/')
                      const downloadUrl = `/api/attachment/${msg.local_path}/${encodeURIComponent(att.filename)}`
                      return (
                        <a
                          key={i}
                          href={downloadUrl}
                          target="_blank"
                          rel="noopener noreferrer"
                          className={`attachment ${isImage ? 'attachment-image' : ''}`}
                          onClick={(e) => e.stopPropagation()}
                        >
                          {isImage ? (
                            <img
                              src={downloadUrl}
                              alt={att.filename}
                              className="attachment-thumbnail"
                            />
                          ) : (
                            <span className="attachment-icon">📄</span>
                          )}
                          <span className="attachment-info">
                            <span className="attachment-name">{att.filename}</span>
                            <span className="attachment-size">{formatFileSize(att.size)}</span>
                          </span>
                        </a>
                      )
                    })}
                  </div>
                </div>
              )}
            </>
          )}
        </div>
      )}
    </div>
  )
}

export function ThreadViewer() {
  const { '*': threadId } = useParams()
  const { uiStyle, actualTheme } = useTheme()
  const isDark = actualTheme === 'dark'

  // Fetch thread data
  const { data: thread, isLoading, error } = useQuery({
    queryKey: ['thread', threadId],
    queryFn: () => fetchThread(threadId!),
    enabled: !!threadId,
  })

  const messages = thread?.messages ?? []

  // URL param for expanded messages
  const expandedParam = useMemo(() => makeExpandedParam(messages.length), [messages.length])
  const [expandedIndices, setExpandedIndices] = useUrlParam('m', expandedParam)

  // Compute actual expanded set, resolving -1 sentinel to last message
  // Parse URL directly to handle initial load before hook state is fully synced
  const expandedMessages = useMemo(() => {
    if (messages.length === 0) return new Set<number>()

    const urlParams = new URLSearchParams(window.location.search)
    const mParam = urlParams.get('m')

    let indices: number[]
    if (mParam === null) {
      indices = [messages.length - 1]
    } else if (mParam === '') {
      indices = []
    } else {
      indices = mParam.split(' ').map(s => parseInt(s, 10)).filter(n => !isNaN(n))
    }

    return new Set(indices.filter(i => i >= 0 && i < messages.length))
  }, [messages.length, expandedIndices])

  const toggleMessage = useCallback((idx: number) => {
    const currentExpanded = new Set(
      expandedIndices.map(i => i === -1 ? messages.length - 1 : i).filter(i => i >= 0)
    )

    if (currentExpanded.has(idx)) {
      currentExpanded.delete(idx)
    } else {
      currentExpanded.add(idx)
    }

    setExpandedIndices(Array.from(currentExpanded).sort((a, b) => a - b))
  }, [expandedIndices, messages.length, setExpandedIndices])

  if (isLoading) {
    return <div className="thread-viewer">Loading...</div>
  }

  if (error) {
    return (
      <div className="thread-viewer">
        <Link to="/" className="back-link">← Back to Dashboard</Link>
        <div className="error">{error instanceof Error ? error.message : 'Failed to load thread'}</div>
      </div>
    )
  }

  if (!thread || messages.length === 0) {
    return (
      <div className="thread-viewer">
        <Link to="/" className="back-link">← Back to Dashboard</Link>
        <div className="error">Thread not found</div>
      </div>
    )
  }

  const threadSubject = messages[0]?.subject || '(no subject)'

  return (
    <div className={`thread-viewer ui-style-${uiStyle}`}>
      <Link to="/" className="back-link">← Back to Dashboard</Link>

      <div className="thread-header">
        <h1 className="thread-subject">{threadSubject}</h1>
        <span className="message-count">{thread.count} messages</span>
      </div>

      <div className="thread-messages">
        {messages.map((msg, idx) => (
          <MessageCard
            key={msg.message_id || idx}
            msg={msg}
            idx={idx}
            isExpanded={expandedMessages.has(idx)}
            onToggle={() => toggleMessage(idx)}
            uiStyle={uiStyle}
            isDark={isDark}
          />
        ))}
      </div>
    </div>
  )
}
