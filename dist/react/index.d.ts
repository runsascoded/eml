import * as react from 'react';
import { ReactNode } from 'react';
import { T as Theme, a as DateOptions } from '../date-Bpl6VvFI.js';
import { B as Body, M as Message$1, T as Thread$1, a as Attachment, c as ThreadSummary, A as Address } from '../types-DAtuChoP.js';

type LoadBody = (message: Message$1) => Promise<Body>;
interface ExpandedOptions {
    /** Controlled: the ids of the open messages. Pair with `onExpandedChange` (e.g. to keep them in the URL). */
    expanded?: ReadonlySet<string>;
    /** Called with the next open set on every change (controlled or not). */
    onExpandedChange?: (expanded: Set<string>) => void;
    /** A message to open, e.g. from a permalink. */
    linkedId?: string;
}
/** What's open before the reader toggles anything: the latest message, plus the linked one. */
declare function defaultExpanded(thread: Thread$1, linkedId?: string): Set<string>;
/**
 * Which messages are open. Toggles compute from the latest set, not the last rendered one, so several toggles before a
 * re-render (or before a controlling host's URL update lands) all apply.
 */
declare function useExpanded(thread: Thread$1, { expanded, onExpandedChange, linkedId }?: ExpandedOptions): {
    open: ReadonlySet<string>;
    toggle: (id: string) => void;
    set: (next: Set<string>) => void;
};
type BodyState = {
    status: 'loading';
} | {
    status: 'error';
    error: Error;
} | {
    status: 'ready';
    body: Body;
};
/** A message's body: inline if the thread carried it, else loaded once (per `cache`) with `load`. */
declare function useBody(message: Message$1, load: LoadBody | undefined, cache: Map<string, Promise<Body>>): BodyState;

interface ThreadProps extends ExpandedOptions {
    thread: Thread$1;
    /** Loads a message whose body the thread omits. Called at most once per message (while the thread is shown). */
    loadBody?: LoadBody;
    /** A message's permalink, for "Copy link". */
    messageHref?: (message: Message$1) => string;
    /** Where to open an attachment (else `attachment.url`). */
    attachmentHref?: (message: Message$1, attachment: Attachment) => string | undefined;
    /** Extra per-message actions, beside "Copy link". */
    actions?: (message: Message$1) => ReactNode;
    /** Message bodies: `paper` (default) or `adaptive` (follows `dark`). */
    theme?: Theme;
    /** Whether the host page is dark (the thread's chrome, and `adaptive` bodies). */
    dark?: boolean;
    /** Show the subject and message count (default true). */
    showHeader?: boolean;
    /** The DOM id of a message's element, for `#` links (default `m-<id>`). */
    anchorId?: (message: Message$1) => string;
    /** Locale and time zone for dates. */
    dateOptions?: Omit<DateOptions, 'now'>;
    className?: string;
}
/**
 * An email thread: a card per message, collapsed to a one-line preview except the latest (and a linked) one. Bodies
 * render sanitized in shadow roots; bodies the thread omits load on first expand, via `loadBody`.
 */
declare function Thread(props: ThreadProps): react.JSX.Element;
interface MessageProps {
    message: Message$1;
    open: boolean;
    onToggle: (id: string) => void;
    theme?: Theme;
    dark?: boolean;
}
/** Memoized: toggling one message re-renders only that one (a thread's HTML can run to megabytes). */
declare const Message: react.NamedExoticComponent<MessageProps>;

interface ThreadListProps {
    threads: ThreadSummary[];
    /** A thread's URL: rows become links (open in a new tab with the usual modifiers). */
    threadHref?: (thread: ThreadSummary) => string;
    /** Called on a plain click (instead of following `threadHref`), e.g. to route client-side. */
    onSelect?: (thread: ThreadSummary) => void;
    selectedId?: string;
    /** Show "Load more" (calls `onLoadMore`). */
    hasMore?: boolean;
    onLoadMore?: () => void;
    loading?: boolean;
    /** Shown when `threads` is empty and not loading. */
    empty?: ReactNode;
    dark?: boolean;
    dateOptions?: DateOptions;
}
/** Who's on a thread, compactly: one sender's full name, else first names ("Pat, Sam, Jo …"). */
declare function participantsLabel(participants: ThreadSummary['participants'], max?: number): string;
/** A list of threads (browse or search results): who, subject, preview, date. */
declare function ThreadList({ threads, threadHref, onSelect, selectedId, hasMore, onLoadMore, loading, empty, dark, dateOptions }: ThreadListProps): react.JSX.Element;

interface MessageBodyProps {
    body: Pick<Body, 'html' | 'text'>;
    /** Resolves `cid:` images to URLs (see `sanitize`). Keep it stable (memoized): a new one re-sanitizes. */
    resolveCid?: (contentId: string) => string | undefined;
    theme?: Theme;
    dark?: boolean;
    foldLabel?: string;
}
/**
 * A message's body: sender HTML sanitized (once per remote-images choice) and rendered in a shadow root, quoted history
 * folded. Remote images stay blocked behind a "Load N remote images" button.
 */
declare function MessageBody({ body, resolveCid, theme, dark, foldLabel }: MessageBodyProps): react.JSX.Element;

interface AddressChipProps {
    address: Address;
    /** Show the address after the name. */
    full?: boolean;
    dark?: boolean;
}
/** A name (or `Name <addr>`), with a tooltip showing the full address and a copy button. */
declare function AddressChip({ address, full, dark }: AddressChipProps): react.JSX.Element;
interface AddressesProps {
    label: string;
    addresses: Address[];
    full?: boolean;
    dark?: boolean;
}
/** A labeled row of recipients ("To", "Cc", …); renders nothing when empty. */
declare function Addresses({ label, addresses, full, dark }: AddressesProps): react.JSX.Element | null;

interface AttachmentsProps {
    attachments: Attachment[];
    /** Where to open an attachment; falls back to `attachment.url`. No link when neither. */
    href?: (attachment: Attachment) => string | undefined;
}
/** Attachment cards: a thumbnail for images (when there's a URL), the name and size. */
declare function Attachments({ attachments, href }: AttachmentsProps): react.JSX.Element | null;

/** A round avatar with the person's initials, colored by a hash of their address. */
declare function Avatar({ address }: {
    address: Address;
}): react.JSX.Element;

export { AddressChip, type AddressChipProps, Addresses, type AddressesProps, Attachments, type AttachmentsProps, Avatar, type BodyState, type ExpandedOptions, type LoadBody, Message, MessageBody, type MessageBodyProps, Thread, ThreadList, type ThreadListProps, type ThreadProps, defaultExpanded, participantsLabel, useBody, useExpanded };
