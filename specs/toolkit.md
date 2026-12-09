# eml as a toolkit: Python tools + an embeddable TS/React thread viewer

From the 380nwk-budget session (`~/c/380nwk/budget`), 2026-12-01, after the user's direction: eml becomes a monorepo of tools and UI / headless components for EML archives, in Python and TS, published to PyPI and npm, and made right for two orgs' real use cases: 380NWK (condo board) and EPC (Embankment Preservation Coalition). This session (eml) does the implementing and refactoring here; the 380nwk-budget session adopts the result on the 380NWK side. The full discussion is in that session's transcript (`/read 380nwk/budget`).

## Use cases

### 380NWK: a board mail archive inside the building site

- Source: the board mailbox ryan@380nwk.org (Zoho). It receives the board and management Google Groups, and holds the 2019–2025 Gmail history that `eml` pushed in Dec 2025. ~7.4k messages archived (2026-12-01), 1.6k threads.
- Pipeline today (380nwk repo):
  - `hoa mail pull` (Zoho IMAP → `drive/Mail/zoho/<folder>/<uidvalidity>/<uid>.eml`).
  - `hoa mail ingest` (parse, drop duplicates and automated mail, thread, upsert into a Cloudflare D1).
- Serving: a Worker serves `/api/mail/t/<thread>` and `/mail/m/<message>` to signed-in readers, and the page renders them at `380nwk.org/mail/t/<thread>`. Who sees what is decided by which messages the Worker serves:
  - the board sees everything;
  - T&C (the management company) sees only messages a `tc-mgt.com` address sent or received;
  - owners see none.
- Handbook pages link each claim to a single message (`/mail/m/<id>`), so permalinks per message and per thread are load-bearing.
- Readers are mostly people who were on the thread. Granting access is no different from forwarding it. The point is that everyone can see the same thread, threaded, and that other pages can link to it.

### EPC: a large multi-account archive

- ~386k `.eml` (66 GB) in 5 accounts (`gw`, `gw-mcrowley`, `gw-jon`, `gw-cdonnelly`, `gw-ryan`) on the crucial-x6 volume (`/Volumes/crucial-x6/epc/`, symlinked from `~/c/epc/gw*`), pulled with `eml pull`, browsed with `eml serve`.
- The org's site (embankment.org, `~/c/epc/www`) is also a Cloudflare Worker with D1.
- The user is about to work on EPC mail again, both FE and BE. Take EPC's requirements from the user and from this session's own history. Scale (search, lazy loading, multi-account threads) matters more here than at 380NWK.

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
2. **Core.** Port `mail-text.ts` and its tests, `sanitize`, `foldQuotes` / `isForward`, `renderBody`, plain-text folding.
3. **React.** `<Thread>` and the rest, merging both viewers. eml's `ThreadViewer` becomes a thin host around it.
4. **`eml serve`** emits the shared schema; bodies load lazily.
5. **380NWK adopts** (the 380nwk-budget session does this side; message it as `380nwk-budget`): `pds gh eml.js`; the Worker emits the schema with lazy bodies; `MailThread.tsx` becomes a host.
6. **Python.** Zoho robustness in `eml pull`, the MIME → `Message` export, configurable automated-mail rules. Then 380NWK drops `hoa mail pull`.
7. **`eml.js/parse`** with postal-mime, plus parity fixtures against Python's `email` parsing.

EPC work slots in wherever the user directs: likely search and lazy loading at 386k messages, threads across accounts, and links others can open.

## Open questions for the user

- Root export: core (proposed) or React (as in `use-prms`)?
- EPC hosting: local `eml serve` only, or a Worker like 380NWK's (raw `.eml` in R2, index in D1)? At 66 GB the raw mail can't go in D1.

## Notes

- The eml worktree has the user's uncommitted files (`README.md` modified; `EMAIL_MIGRATION_SPEC.md`, `docs/*.md`, `ui/.pnpm-dep-source.json` untracked). Leave them.

[postal-mime]: https://github.com/postalsys/postal-mime
