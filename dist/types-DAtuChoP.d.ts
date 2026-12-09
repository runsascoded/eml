/**
 * Wire format for email threads, shared by eml's Python server and any other host (e.g. a Worker over D1).
 * JSON Schema: `schema/thread.schema.json` at the repo root; examples: `fixtures/threads/`.
 *
 * Content is as sent: no field is redacted or rewritten. What a reader may see is the host's choice of which
 * messages (and threads) to serve.
 */
interface Address {
    /** Display name, as sent. */
    name: string | null;
    /** Email address, as sent. */
    addr: string | null;
}
interface Attachment {
    name: string;
    /** Bytes. */
    size?: number;
    contentType?: string;
    /** Where the attachment can be fetched; absent when the host only lists it. */
    url?: string;
    thumbnailUrl?: string;
    /** The part's `Content-ID` (without `<>`), for resolving `cid:` references in the HTML. */
    contentId?: string;
    /** Shown in the body (its `cid:` is referenced there), so not listed with the attachments. */
    inline?: boolean;
}
/** A message's content, served inline on a `Message` or separately (lazily) by a host's `loadBody`. */
interface Body {
    /** Untrusted sender HTML: sanitize before rendering. Null when the message has no HTML part. */
    html: string | null;
    /** Plain-text part. Null when the message has none. */
    text: string | null;
    /** When given, replaces the message's attachment list (hosts whose thread listing can't afford to parse MIME). */
    attachments?: Attachment[];
}
interface Message {
    /** The host's stable id, used in links. */
    id: string;
    /** RFC 5322 `Message-ID`. */
    messageId?: string;
    /** ISO 8601. */
    sentAt: string;
    from: Address;
    to: Address[];
    cc: Address[];
    bcc?: Address[];
    subject: string | null;
    /** Preview text computed by the server; otherwise clients compute `previewText` from the body. */
    snippet?: string;
    /** Omitted (`undefined`) until loaded: see `Body`. */
    html?: string | null;
    text?: string | null;
    attachments: Attachment[];
    inReplyTo?: string;
    references?: string[];
}
interface Thread {
    id: string;
    subject: string | null;
    /** ISO 8601: the first and last messages' `sentAt`. */
    firstAt: string;
    lastAt: string;
    /** In send order. */
    messages: Message[];
}
/** A thread in a list or search results: enough for a row, without its messages. */
interface ThreadSummary {
    id: string;
    subject: string | null;
    firstAt: string;
    lastAt: string;
    /** Messages in the thread. */
    count: number;
    /** Senders, in the order they first wrote. */
    participants: Address[];
    /** Preview of the latest message, or of the search hit. */
    snippet?: string;
    hasAttachments?: boolean;
}
/** One page of a thread list or search. */
interface ThreadPage {
    threads: ThreadSummary[];
    /** Total matching threads, when the host knows it cheaply. */
    total?: number;
    /** Opaque cursor for the next page; absent or null at the end. */
    next?: string | null;
}
/** Whether a message's body is inline (else the host loads it). */
declare function hasBody(message: Message): boolean;

export { type Address as A, type Body as B, type Message as M, type Thread as T, type Attachment as a, type ThreadPage as b, type ThreadSummary as c, hasBody as h };
