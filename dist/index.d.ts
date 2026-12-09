import { B as Body, M as Message, A as Address } from './types-DAtuChoP.js';
export { a as Attachment, T as Thread, b as ThreadPage, c as ThreadSummary, h as hasBody } from './types-DAtuChoP.js';
export { B as BodyContent, D as DARK_CSS, a as DateOptions, P as PAPER_CSS, R as RenderOptions, S as SafeHtml, b as SanitizeOptions, c as Sanitized, T as Theme, f as formatFullDate, d as formatShortDate, r as renderBody, s as sanitize } from './date-Bpl6VvFI.js';

/** Plain-text helpers: what a message itself says, apart from the history it quotes or forwards. */
/** The text before any quoted or forwarded history. */
declare function ownText(text: string): string;
/** A forwarded message's header (marker line, then From/Date/Subject/To/Cc lines) → the forwarded text after it. */
declare function forwardedText(text: string): string;
/** One-line preview: the message's own words; for a bare forward, the forwarded words. */
declare function previewText(text: string, max?: number): string;
/**
 * Plain text split where its reply history starts (an "On … wrote:" attribution, `>` quoting, an Outlook
 * `From:`/`Sent:` header, "Original Message"), for folding. Forwarded messages stay in `own`: they are what their
 * email is about. A message that is all history isn't split.
 */
declare function splitQuoted(text: string): {
    own: string;
    quoted: string | null;
};

/** Quote folding for rendered email HTML: quoted history collapses behind a toggle, forwarded messages stay open. */
/** Quoted history as Gmail, Apple Mail, Outlook and Yahoo mark it up. `id`s are matched by suffix: `sanitize` prefixes them. */
declare const QUOTE_SELECTOR = ".gmail_quote, blockquote[type='cite'], [id$='divRplyFwdMsg'], [id$='appendonsend'], [id*='yahoo_quoted']";
/**
 * Whether quote markup `el` holds a forwarded message (the substance of its email, not history to hide). Gmail and
 * Superhuman put the forward header just before or atop a `.gmail_quote`, Apple Mail before a `blockquote`, Outlook in
 * its divider (`Subject: FW:`).
 */
declare function isForward(el: Element): boolean;
/**
 * Collapse quoted history in `root` behind `<details class="fold">` toggles; forwarded messages stay open (their own
 * quoted history still folds). Without quote markup, an "On … wrote:" line and what follows it fold. Returns the
 * number of folds made.
 */
declare function foldQuotes(root: ParentNode, label?: string): number;

/**
 * A body's own words on one line: quoted history and signatures dropped, forwards kept (a bare forward previews the
 * forwarded text), then cut by `previewText`'s rules for history that isn't marked up. A message that is all history
 * keeps its full text. Python's `eml.preview.body_preview` is the twin (`fixtures/text/body-preview.json`).
 */
declare function bodyPreview(body: Pick<Body, 'html' | 'text'>, max?: number): string;
/** A message's preview: the server's `snippet` if any, else computed from an inline body ('' when neither). */
declare function messagePreview(message: Message, max?: number): string;

/** What to call a sender or recipient: their name, else their address. */
declare function displayName(a: Address): string;
/** `Name <addr>`, or whichever part is present. */
declare function formatAddress(a: Address): string;
/** One or two letters for an avatar: first and last name initials, else the first two letters of the name or address. */
declare function initials(a: Address): string;
/** An address header (`To`, `Cc`, …) → addresses, for hosts that only have header strings. Quoted names may hold commas. */
declare function parseAddressList(header: string | null | undefined): Address[];

/** Human-readable byte count: `512 B`, `1.5 KB`, `2.3 MB`, `1.1 GB`. */
declare function formatBytes(bytes: number): string;
/** A stable hue (0–359) for a person's avatar, from their address (else name). */
declare function avatarHue(a: Address): number;
/** A first name for compact lists ("Pat, Sam, Jo"): the name's first word, else the address's local part. */
declare function shortName(a: Address): string;

export { Address, Body, Message, QUOTE_SELECTOR, avatarHue, bodyPreview, displayName, foldQuotes, formatAddress, formatBytes, forwardedText, initials, isForward, messagePreview, ownText, parseAddressList, previewText, shortName, splitQuoted };
