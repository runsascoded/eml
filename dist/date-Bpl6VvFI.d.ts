/** Sanitized sender HTML: the only HTML `renderBody` accepts. */
type SafeHtml = string & {
    readonly __brand: 'SafeHtml';
};
interface SanitizeOptions {
    /** Load remote images and backgrounds. Off by default: a loaded image tells the sender who read the message, and when. */
    remote?: boolean;
    /** Resolves a `cid:` image (an inline attachment's `Content-ID`) to a URL the host serves it at. */
    cid?: (contentId: string) => string | undefined;
}
interface Sanitized {
    html: SafeHtml;
    /** Remote resources removed (images, backgrounds, stylesheet `url()`s and `@import`s); 0 when `remote`. */
    blocked: number;
}
/**
 * Untrusted sender HTML → HTML safe to render on a signed-in host page: no scripts, event handlers, forms, frames or
 * `<base>`/`<meta>`/`<link>`; links open in a new tab without referrer; `id`/`name` values are prefixed
 * (`user-content-…`) so they can't clobber page globals; remote resources are dropped until `remote` is set. Sender
 * `<style>`s are kept (minus remote resources) for `renderBody`'s shadow root.
 */
declare function sanitize(html: string, { remote, cid }?: SanitizeOptions): Sanitized;

/**
 * - `paper` (default): a light page whatever the host's theme. Senders hard-code dark text, so this keeps their colors.
 * - `adaptive`: follows the host's dark mode (`dark`), overriding the sender's colors when dark.
 */
type Theme = 'paper' | 'adaptive';
interface RenderOptions {
    theme?: Theme;
    /** For `adaptive`: whether the host is dark. Defaults to the reader's `prefers-color-scheme`. */
    dark?: boolean;
    /** The toggle text on folded quotes. */
    foldLabel?: string;
}
interface BodyContent {
    /** From `sanitize`. Takes precedence over `text`. */
    html: SafeHtml | null;
    text: string | null;
}
declare const PAPER_CSS = "\n:host { display: block; padding: 12px 14px; border-radius: 8px; background: #fff; color: #222; color-scheme: light; font: 15px/1.5 -apple-system, BlinkMacSystemFont, \"Segoe UI\", sans-serif; overflow-wrap: anywhere; }\n.body { max-width: 100%; overflow-x: auto; }\nimg { max-width: 100%; height: auto; }\ntable { max-width: 100%; }\na { color: #1268bd; }\npre.text { white-space: pre-wrap; font: inherit; margin: 0; }\np.empty { color: #66717d; font-style: italic; margin: 0; }\ndetails.fold > summary { cursor: pointer; color: #66717d; font-size: 13px; list-style: none; margin: 8px 0; }\ndetails.fold > summary::-webkit-details-marker { display: none; }\nblockquote { margin: 0 0 0 8px; padding-left: 10px; border-left: 2px solid #d6dce2; }\n";
declare const DARK_CSS = "\n:host { background: #1e1f22; color: #e6e6e6; color-scheme: dark; }\n.body *, .body *::before, .body *::after { color: #e6e6e6 !important; border-color: #555 !important; }\n.body a, .body a * { color: #6cb6ff !important; }\n.body table, .body tr, .body td, .body th, .body div, .body span, .body p { background-color: transparent !important; }\n.body blockquote, .body blockquote *, .body .gmail_quote, .body .gmail_quote * { color: #9a9a9a !important; }\np.empty, details.fold > summary { color: #9a9a9a; }\nblockquote { border-left-color: #555; }\n";
/**
 * Render a message body into `host`'s shadow root (created if needed), so the email's styles can't reach the page,
 * nor the page's the email. HTML gets quote folding; plain text folds its reply history. Re-rendering replaces it.
 */
declare function renderBody(host: HTMLElement, content: BodyContent, { theme, dark, foldLabel }?: RenderOptions): ShadowRoot;

interface DateOptions {
    /** Reference time for relative dates (default: now). */
    now?: Date;
    locale?: string;
    timeZone?: string;
}
/**
 * Compact date for a message list: the time today, "Yesterday", the weekday within a week, else month and day (with
 * the year when it isn't this year's; archives span many).
 */
declare function formatShortDate(iso: string, { now, locale, timeZone }?: DateOptions): string;
/** Full date and time, e.g. for a message's header. */
declare function formatFullDate(iso: string, { locale, timeZone }?: Omit<DateOptions, 'now'>): string;

export { type BodyContent as B, DARK_CSS as D, PAPER_CSS as P, type RenderOptions as R, type SafeHtml as S, type Theme as T, type DateOptions as a, type SanitizeOptions as b, type Sanitized as c, formatShortDate as d, formatFullDate as f, renderBody as r, sanitize as s };
