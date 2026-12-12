# eml as a toolkit: Python tools + an embeddable TS/React thread viewer

From the 380nwk-budget session (`~/c/380nwk/budget`), 2026-12-01, after the user's direction: eml becomes a monorepo of tools and UI / headless components for EML archives, in Python and TS, published to PyPI and npm, and made right for real use cases: a condo board's mail archive (380NWK), and moving an organization's mailboxes from one provider to another. This session (eml) does the implementing and refactoring here; the 380nwk-budget session adopts the result on the 380NWK side. The full discussion is in that session's transcript (`/read 380nwk/budget`).

## Use cases

### 380NWK: a board mail archive inside the building site

- Source: the board's mailbox (Zoho). It receives the board and management Google Groups, and holds the 2019–2025 Gmail history that `eml` pushed in Dec 2025. ~7.4k messages archived (2026-12-01), 1.6k threads.
- Pipeline today (380nwk repo):
  - `hoa mail pull` (Zoho IMAP → `drive/Mail/zoho/<folder>/<uidvalidity>/<uid>.eml`).
  - `hoa mail ingest` (parse, drop duplicates and automated mail, thread, upsert into a Cloudflare D1).
- Serving: a Worker serves `/api/mail/t/<thread>` and `/mail/m/<message>` to signed-in readers, and the page renders them at `380nwk.org/mail/t/<thread>`. Who sees what is decided by which messages the Worker serves:
  - the board sees everything;
  - the management company sees only messages an address at its domain sent or received;
  - owners see none.
- Handbook pages link each claim to a single message (`/mail/m/<id>`), so permalinks per message and per thread are load-bearing.
- Readers are mostly people who were on the thread. Granting access is no different from forwarding it. The point is that everyone can see the same thread, threaded, and that other pages can link to it.

### Migrations: an organization's mailboxes, between providers

- Dec 2026: 5 Yahoo mailboxes (~122k messages, the largest 87k) moved to Google Workspace, one repo per mailbox: pull, push, verify message by message, copy read/starred state (`eml flags`), switch MX, then a final catch-up pull and push.
- Nothing is kept afterwards: the new provider holds the mail, and the local copies are deleted once the cutover settles (user, 2026-12-12).
- Scale matters for `eml web`, which views these archives locally: search and lazy loading at 87k messages.

The toolkit should serve both without either one's specifics leaking into it. That makes it an existence proof of a broadly useful toolkit.

## Principles

1. **Faithful rendering.** The toolkit never alters a message's content: no redaction, no rewriting of addresses. A mail client doesn't redact, and neither should this. What a reader may see is the host's decision, made by choosing which messages to serve. (User, 2026-12-01; 380NWK dropped its address redaction the same day.)
2. **Safe for hosted use by default.** Sender HTML is untrusted, and readers are signed in to the host site.
   - Sanitize the HTML: DOMPurify.
   - Never run the sender's scripts.
   - Isolate the email's styles from the page (a shadow root).
   - Block remote images and backgrounds until the reader opts in (they are read receipts).
   - Open links in a new tab with `rel="noopener noreferrer nofollow"`.

   eml's current `<iframe sandbox="allow-scripts allow-same-origin">` with an injected script must go: with both flags set, the email's own scripts run with the host page's origin.
3. **Data-source agnostic.** Components take a thread (and fetch functions) as props. Nothing hard-codes `/api/...` endpoints, a router, a theme context, or a UI kit.
4. **One wire format, owned here:** a JSON Schema plus the TS types and the Python model, with shared fixtures (`.eml` in → expected JSON out) run by both pytest and vitest, so the Python and TS sides can't drift.
5. **Fast on big threads.** One 380NWK thread is 60 messages and 4.6 MB of HTML. Work per message (preview, sanitize) happens once, not on every render; bodies load lazily.

## Layout and names

A disky-style polyglot monorepo (one tree; the languages do different jobs), rather than thrds-style parallel `py`/`ts` branches (there the same features are ported between languages). Only small pieces should exist in both languages here; see "Python and TS overlap".

```
eml/
  pyproject.toml, src/eml/      PyPI `eml-cli` (CLI and import name `eml`): pull/push, storage, index, serve
  pnpm-workspace.yaml
  js/eml.js/                    npm `eml.js`
  ui/                           eml's own app (dashboard, folders, search, sync); consumes `eml.js` via `workspace:*`
  schema/thread.schema.json     the wire format
  fixtures/                     shared cases (threads; later `.eml` → expected JSON)
  specs/
```

**Names** (checked 2026-12-01):
- **npm:** `eml.js` is free, and so are `emljs` and `eml-js`, so npm's similar-name rule shouldn't block it. `eml` is taken by an unrelated package (last published 2022).
- **PyPI:** `eml` was rejected for the user earlier as too similar to existing names. `eml-cli` is registered (0.0.0, the user's placeholder); keep it, with `eml` as the import and CLI name.

**Package shape.** Follow the user's existing convention (`use-prms`: `.`/`./core`/`./vue`; `@open-athena/auth`: `./react`/`./vue`): one package with subpath exports per binding, and the framework as an optional peer dependency.
- **`eml.js`** (core, no framework):
  - the wire types;
  - `previewText` / `ownText` / `forwardedText`;
  - `sanitize(html, { remote }) → { html, blocked }`;
  - `foldQuotes(root)` and `isForward(el)`;
  - `renderBody(host, message, opts)` (shadow root plus base CSS);
  - plain-text quote folding;
  - address formatting.
- **`eml.js/react`:**
  - components: `<Thread>`, `<Message>`, `<MessageBody>`, `<Addresses>`, `<Attachments>`;
  - hooks, e.g. which messages are expanded, with a pluggable persistence adapter so a host can keep it in the URL with `use-prms`.
- **`eml.js/parse`:** `parseEml(raw) → Message` via [postal-mime] (MIT-0, 4.2.1, runs in Node, browsers and Workers). It is a parser, not a viewer, so it complements this toolkit. Uses: opening a dropped or attached `.eml` as a thread in the browser, and parsing inside a Worker (no Python there).
- **`eml.js/vue`:** only when a Vue consumer appears.

Root `.` = core, not React; this is a new package, with no back-compat reason to copy `use-prms`'s React root. Confirm with the user.

**Publishing:** npm-dist in `package_dir` mode, as disky does for `@open-athena/treemap` (`package_dir: packages/treemap`). The repo has no bare `dist` branch, so a namespaced `dist/eml.js` is free. Consumers pin it by SHA via `pds gh`.

## Wire format (proposal; reconcile with `ui/src/types.ts`)

The two current shapes:
- **eml:** `ThreadResponse { thread_id, thread_slug, count, messages: ThreadMessage[] }`, plus `EmailData { headers: {from, to, cc: string,...}, body_html, body_plain, attachments }` fetched per message by `local_path`. Addresses are header strings, parsed client-side by a regex.
- **380NWK** (`www/src/mail.ts`): `MailThread { id, subject, firstAt, lastAt, importedAt, messages: MailMessage[] }`, with `MailMessage { id, sentAt, from: {name, addr}, to[], cc[], subject, html, text, attachments: {name, url?}[] }` and bodies inline.

Proposed unification: structured addresses (parsed once, on the server), camelCase, and optional bodies (absent means call `loadBody`).

```ts
interface Address { name: string | null; addr: string | null }
interface Attachment { name: string; size?: number; contentType?: string; url?: string; thumbnailUrl?: string }
interface Message {
  id: string                 // the host's stable id, used in links (eml: path- or hash-based; 380NWK: Gmail ids and `z…`)
  messageId?: string         // RFC 5322 Message-ID
  sentAt: string             // ISO 8601
  from: Address; to: Address[]; cc: Address[]
  subject: string | null
  snippet?: string           // optional server-computed preview; otherwise the client computes `previewText`
  html?: string | null; text?: string | null   // omitted: load with `loadBody`
  attachments: Attachment[]
  inReplyTo?: string; references?: string[]
}
interface Thread { id: string; subject: string | null; firstAt: string; lastAt: string; messages: Message[] }
```

Props the host supplies to `<Thread>`:
- `loadBody(message)`;
- `messageHref(message)` (for "Copy link" and anchors);
- `attachmentHref(message, attachment)`;
- `expanded` / `onExpandedChange` (controlled, or the default: the latest message plus the linked one);
- `theme: "paper" | "adaptive"`:
  - **paper** (default): a light page whatever the site theme. Senders hard-code dark text, so this keeps faithful colors.
  - **adaptive:** eml's dark-mode override; opt in.
- a slot for per-message actions.

## What to keep from each viewer

From 380NWK: `www/src/pages/MailThread.tsx`, `www/src/mail-text.ts`, `www/src/mail-text.test.mjs` (commit `a4b2809` in `~/c/380nwk/budget`).
- **Sanitizing:** a DOMPurify instance with:
  - `FORBID_TAGS`: form, input, button, textarea, select, link, meta, base, iframe, object, embed;
  - `FORBID_ATTR`: id, name;
  - the remote-resource hook: `src`, `srcset`, `background`, `poster` and `style` `url()` are blocked and counted, then shown on "Load N remote images";
  - links get `target=_blank` with `rel=noopener noreferrer nofollow`.
- **Shadow-root rendering** with base CSS (light paper, max-width images, folded-quote styling).
- **Quote folding:** `.gmail_quote, blockquote[type='cite'], #divRplyFwdMsg, #appendonsend, [id*='yahoo_quoted']`; Outlook's history after its divider is moved into the fold. A forward stays open (`isForward`). The forward marker is before the quote and has no later "wrote:" (Superhuman and Gmail put forwards inside `.gmail_quote`), or the quote opens with "Forwarded message" or "Begin forwarded message", or an Outlook divider says `Subject: FW:`.
- **Previews** are the message's own words: one line per block or `<br>`, cut at quoted or forwarded history. A bare forward previews the forwarded text. The rules and 6 tests are in `mail-text.ts`.
- **Performance:**
  - a memoized `Message` with a stable `onToggle(id)`;
  - the preview computed once per message;
  - sanitize only when a message is expanded.

  Measured in Chrome: 300 ms → 10–25 ms per toggle on the 60-message, 4.6 MB thread. Before, every toggle re-ran DOMParser and DOMPurify over all 60 messages.
- **Links:** `#m-<id>` anchors scroll to and open the linked message, and `/mail/m/<id>` resolves a message to its thread.
- **Ingest:** `cid:` and `data:` images are stripped (`CID_IMG_RE` in `hoa/archive/mime.py`) until attachments are served.

From eml (`ui/src/components/ThreadViewer.tsx`):
- avatars and initials, relative dates;
- recipient chips with a copy-address tooltip. Rebuild them on `@floating-ui/react`, not MUI: the user's standard is floating-ui tooltips, and the library shouldn't pull in MUI;
- attachment cards with sizes and thumbnails (`/api/thumbnail`);
- lazy bodies;
- expansion state in the URL (`?m=` indices) as an optional adapter;
- plain-text quote folding (`On … wrote:`, `>` lines), `On … wrote:` detection in HTML without quote markup, Yahoo quotes;
- the "adaptive" dark-mode body as a theme option.

Drop from eml: the iframe with `allow-scripts allow-same-origin` and the injected script; polling the iframe height every 500 ms for 5 s; the copy-pasted quote-wrapping code (three copies).

## Python side

- **`eml pull` vs 380NWK's `hoa mail pull`.** eml already has `ZohoClient`; `hoa/archive/imap.py` duplicates the pull. Port its robustness into eml, then 380NWK switches to `eml pull` and deletes its copy.
  - **The problem:** for some messages, Zoho's literal byte count doesn't match what it sends, and `imaplib` aborts on the leftover bytes.
  - **The fix** (`Session`, `fetch_group`): reconnect and re-select, retry per UID with `BODY.PEEK[]`, then `RFC822` (a read-only EXAMINE keeps `\Seen` unset), then `BODY.PEEK[HEADER]` + `BODY.PEEK[TEXT]`. Fetch in batches of ~20 MB by `RFC822.SIZE`.
- **MIME → `Message` in Python.** `hoa/archive/mime.py` `parse()` handles:
  - Google Groups "'X' via Group" senders (`X-Original-From`, then `X-Original-Sender`);
  - `Date` falling back to the first `Received`;
  - embedded-image stripping;
  - inline-part filtering for attachment lists.

  Move these into eml as the function that emits the shared schema. `automated()` (no-reply senders, account and security notices, sign-in codes, RSVPs, read receipts) is useful generally, but its domain lists are 380NWK's: make them config.
- **Threading.** eml's `index.db` keeps a `thread_id`; 380NWK threads by `In-Reply-To`, then reversed `References`. The two should give the same threads for the same mail; add a fixture.
- **`eml serve`** should return the shared schema: a thread without bodies, plus a per-message body endpoint. `ui/` then uses `eml.js/react` like any other host.

What stays in 380NWK: matching against archived Superhuman-era rows and their Gmail ids; `z…` ids; the D1 export; the Worker's audience scoping; sign-in.

## Python and TS overlap

Keep it minimal. Port logic to the other language only when a runtime needs it:
- previews and quote detection run in the browser (TS), and the server may precompute `snippet` (Python) using the same rules;
- parsing exists in both only because Workers can't run Python (`eml.js/parse`).

Parity comes from shared fixtures, not from re-deriving logic by hand.

## Phases

1. **Scaffold.** ✅ Done.
   - pnpm workspace, `js/eml.js` (tsup, vitest), `fixtures/`, the schema;
   - npm-dist workflow (`package_dir: js/eml.js`);
   - `ui/` consumes the package via `workspace:*`.

   As built:
   - The root is the pnpm workspace (`js/*`, `ui`); `ui/`'s own `pnpm-workspace.yaml` and lockfile are gone, and its `pnpm.overrides` moved to the root `package.json`.
   - `ui/` moved from `@rdub/use-url-params` (a `pds` link to a local clone that no longer exists; the package was renamed) to npm `use-prms` (`useUrlParam` → `useUrlState`, `useUrlParams` → `useUrlStates`). npm `@rdub/use-url-params` 0.1.2 lacks `paginationParam`, which `Search.tsx` uses.
   - Wire format additions: optional `bcc` (Sent-folder mail has it), and `Body { html, text, attachments? }` as `loadBody`'s result. `attachments` there replaces the message's list, for hosts whose thread listing can't parse MIME (eml's index has attachment counts, not names or sizes).
   - Schema at `schema/thread.schema.json`. vitest (ajv) and pytest (`jsonschema` + `rfc3339-validator`, without which `date-time` isn't checked) each validate `fixtures/threads/*.json` and two rejections.
   - CI: a `js` job (typecheck, tests, both builds); `build-dist.yml` publishes `dist/eml.js` on pushes to `main` touching `js/eml.js/`.
2. **Core.** ✅ Done. Port `mail-text.ts` and its tests, `sanitize`, `foldQuotes` / `isForward`, `renderBody`, plain-text folding.

   As built (`js/eml.js/src/`; 41 vitest tests):
   - `text.ts`: `ownText` / `forwardedText` / `previewText` as in 380NWK; their 6 cases now live in `fixtures/text/preview.json` (for a future Python `snippet`). New `splitQuoted(text)` for plain-text folding: reply history folds, a forward's header and text stay open.
   - `sanitize.ts`: `sanitize(html, { remote }) → { html: SafeHtml, blocked }`; `renderBody` only accepts the `SafeHtml` brand. Differences from 380NWK's:
     - `id`/`name` are prefixed (`SANITIZE_NAMED_PROPS` → `user-content-…`) instead of forbidden. 380NWK's `FORBID_ATTR: ["id", …]` deleted the ids its own Outlook (`#divRplyFwdMsg`, `#appendonsend`) and Yahoo (`[id*='yahoo_quoted']`) folding looks for; the selectors now match by suffix.
     - Sender `<style>`s are kept, including `<head>` ones (Outlook's `MsoNormal` rules, newsletters), via `FORCE_BODY` and hoisting; the shadow root scopes them.
     - Remote loads are also blocked in `<style>` text (`url()`, `@import`, `image-set()`) and SVG `<image>`/`<use>` `href`s.
   - `fold.ts`: `foldQuotes(root)` / `isForward(el)`, plus eml's fold of an unmarked "On … wrote:" line and what follows.
   - `render.ts`: `renderBody(host, { html, text }, { theme: 'paper' | 'adaptive', dark })`; `PAPER_CSS`, `DARK_CSS`.
   - `preview.ts`: `bodyPreview(body)` (the HTML → text preview from `MailThread.tsx`), `messagePreview(message)` (server `snippet` first).
   - `address.ts`: `displayName`, `formatAddress`, `initials`, `parseAddressList` (quote- and angle-aware; the old regex read `", carl@z.org"` as name `car`, address `l@z.org`).
   - `date.ts`: `formatShortDate` (adds the year for other years' mail) and `formatFullDate`.
   - eml's `ThreadViewer` already uses `sanitize` + `renderBody` (`adaptive` theme); the `allow-scripts allow-same-origin` iframe and its height polling are gone. Checked in Chrome on an 87k-message mailbox's threads: replies fold (Gmail, Apple Mail, Yahoo), originals don't, links get `target`/`rel`, a newsletter's 18 remote images stay blocked until "Load 18 remote images", and its 3 stylesheets apply.
   - 380NWK can adopt the core now (`sanitize`, `renderBody`, `bodyPreview`) ahead of phase 3.
3. **React.** ✅ Done. `<Thread>` and the rest, merging both viewers, plus `<ThreadList>` (browse and search results). eml's `ThreadViewer` becomes a thin host around it.

   As built (`js/eml.js/src/react/`; `eml.js/react`, `eml.js/react/styles.css`):
   - `<Thread thread loadBody messageHref attachmentHref actions theme dark expanded onExpandedChange linkedId …>`: memoized `Message`s with a stable toggle; previews once per message; sanitizing only when open; bodies the thread omits load on first open, cached per thread (a failed load retries on reopening).
   - `useExpanded`: controlled or not. Toggles compute from the latest set, so several before a re-render (or before a host's URL update lands) all apply; eml's old viewer kept only the last.
   - `<MessageBody>`, `<Addresses>` / `<AddressChip>` (floating-ui tooltip: full address + copy; click the rows for full addresses), `<Attachments>` (thumbnails, sizes; inline parts hidden), `<Avatar>` (initials, hue from the address).
   - `<ThreadList threads threadHref onSelect hasMore onLoadMore …>` over new `ThreadSummary` / `ThreadPage` wire types.
   - Styles: plain CSS, `--eml-*` variables whose defaults have zero specificity (`:where`), so a host's own rule wins; `data-eml-dark` switches defaults. eml's `ui/` maps them onto its theme in `main.scss`.
   - `Attachment` gained `contentId` and `inline`; `sanitize({ cid })` resolves `cid:` images to the host's URLs (not counted as remote).
   - React, react-dom and `@floating-ui/react` are optional peers; `.`/`./core` and `./react` share one chunk (one module instance).
4. **`eml serve`** ✅ Done. Emits the shared schema; bodies load lazily. Together with this: the Python MIME → `Message` function and `eml.js/parse`, with parity fixtures (the parsing parts of phases 6 and 7, moved up).

   As built:
   - `eml.message.parse_message` (Python) and `eml.js/parse` `parseEml` (postal-mime) both match `fixtures/eml/*.eml` → `*.json` exactly (5 cases: a Gmail reply, a Google Groups "via" sender, inline `cid:` + attachment, no `Date` (→ `Received`) with `Bcc`, HTML-only base64 with a folded subject and group-syntax `To`).
   - `eml.preview` ports `previewText` (held equal by `fixtures/text/preview.json`); `eml web`'s snippets use it. `eml.preview.body_preview(html, text)` ports `bodyPreview` (11 cases in `fixtures/text/body-preview.json`), parsing HTML with Lexbor (`selectolax`, a new dependency): an HTML5 parser like `DOMParser`, so both sides see the same tree. It lets hosts store `snippet`s at ingest, so threads can omit bodies (asked by 380NWK, whose Worker has no DOM). One rule changed in both languages: an HTML message that is all quote previews its full text, as a text one already did, instead of nothing.
   - Library installs (asked by 380NWK, whose `.venv` grew 262 MB installing `eml-cli` for `body_preview`): the base install is the CLI and library (17 MB: click, rich, pyyaml, humanize, python-dotenv, selectolax); extras `[serve]` (FastAPI, uvicorn, sse-starlette, watchfiles), `[attachments]` (av, PyMuPDF, Pillow) and `[all]`. PyMuPDF, av and Pillow are now imported inside the functions that use them (`index.pdf_text` warns once and skips PDF text without them; `/api/thumbnail` answers 501). Flask was dropped: nothing in the package imported it (only the legacy root `www/app.py`, outside the wheel).
   - Local links (`pds l eml.js`) put `js/eml.js` in the host's pnpm workspace too, so either repo's `pnpm install` repoints `js/eml.js/node_modules` into its own store (380NWK's did on 2026-12-01, breaking this package's typecheck with two `@types/react`; a root `pnpm install` here restores it). The README says what a linking host needs (`resolve.dedupe`, `paths`).
   - `eml web` routes (`src/eml/wire.py`): `GET /api/threads?q=&cursor=` (`ThreadPage`; `q` matches every word via FTS), `/api/threads/{slug}` (`Thread`, no bodies), `/api/messages/{id}` (`Body`, attachments linked to the existing attachment/thumbnail routes), `/api/messages/{id}/thread`. A message's id is its content hash's first 16 hex digits; a thread shows each message once (same Message-ID or content hash: folder copies differ by a header or two).
   - Thread order is by UTC. The index stores dates with their offsets, and the old endpoints order by that text (a `-05:00` reply could sort before its `+00:00` original); the new ones don't.
   - `ui/`: `ThreadViewer` is a host around `<Thread>` (`?m=` indices in the URL; `#m-<id>` opens and scrolls to a message; `/m/<id>` permalinks; older `/thread/<Message-ID>` links redirect). New `/threads?q=` page (`<ThreadList>`), which `EmailBrowser`'s search now targets (it went to `/thread/search`, which isn't a route). `EmailViewer` rendered raw sender HTML with `dangerouslySetInnerHTML` (event-handler attributes would run); it now uses `<MessageBody>`.
   - FTS fixes in `index.py`: `_create_fts` replaced an outdated FTS table (pre-attachment columns) with an *empty* one; it now repopulates. `rebuild_fts` used `DELETE FROM files_fts`, which on an external-content table corrupts a non-matching index ("database disk image is malformed"); it now uses FTS5's `rebuild`.
   - Checked in Chrome on an 87k-message mailbox (threads, list, permalinks) and a small one (search).

   Follow-ups found on that mail:
   - ✅ The 87k mailbox's FTS index was empty, so its search found nothing; `eml index` now rebuilds an inconsistent index.
   - Thread lists show the index's `From` (e.g. "'Pat' via Board"); only `Body` parsing un-wraps Google Groups senders. Index the original sender.
   - The first thread page is slow cold over USB (5–15 s; warm 0.1 s).
   - Threading splits some replies from their originals (seen in that mail); add the threading fixture planned under "Python side".
5. **380NWK adopts** (the 380nwk-budget session does this side; message it as `380nwk-budget`): `pds gh eml.js`; the Worker emits the schema with lazy bodies; `MailThread.tsx` becomes a host.

   Status (2026-12-01, on 380NWK's dev site, uncommitted there until both packages have SHAs: npm `dist/eml.js`, and `eml-cli @ git+…@<sha>`):
   - `MailThread.tsx` is a host around `<Thread>`, on a local link.
   - `hoa mail ingest` stores a `snippet` per message via `eml.preview.body_preview`.
   - The Worker's thread JSON omits bodies (4.6 MB → 36 KB for the 60-message thread), and `/api/mail/m/<id>/body` serves them with the same audience scoping.
   - A message opens in about 110 ms.
6. **Python.** Zoho robustness in `eml pull`, configurable automated-mail rules. Then 380NWK drops `hoa mail pull`.
7. **A shared Worker host layer**, once a second Worker host needs it (likely `js/eml-worker` or an `eml.js/worker` subpath): D1/R2 storage plus routes emitting the shared schema (`Thread`, `Body`, thread pages and search), with an `allow(scopes, message)` hook where each host applies its audience rules. 380NWK's Worker routes are the first instance to generalize from.


## Decisions (user, 2026-12-01, relayed by 380nwk-budget)

1. **Root export = core.** `./core` is an alias of `.`: both map to the same built file (one module instance, no duplicated state or `instanceof` mismatches), as in `use-prms`. React at `./react`, the parser at `./parse`.
2. **No hosted copy of migrated mailboxes.** Planned 2026-12-01 as a live archive on Cloudflare Workers (D1/R2 storage, sign-in, search); dropped 2026-12-12: after a migration the new provider holds the mail, and the local copies are deleted.
3. **Large data stays off the laptop** (its disk is 97% full). Anything over ~100 MB (fixture corpora, indexes, R2 upload staging, big build outputs) goes on the Crucial X6 (`/Volumes/crucial-x6`, 3.6 TB free) or the NAS (`ssh nas`, `/mnt/user`, 27 TB free). Repo fixtures stay small.

## Notes

- The eml worktree has the user's uncommitted files (`README.md` modified; `EMAIL_MIGRATION_SPEC.md`, `docs/*.md`, `ui/.pnpm-dep-source.json` untracked). Leave them.

[postal-mime]: https://github.com/postalsys/postal-mime
