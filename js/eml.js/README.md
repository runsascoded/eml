# eml.js

Render, browse and embed email threads.

| Import | What |
|---|---|
| `eml.js` (= `eml.js/core`) | The wire format (`Thread`, `Message`, `Body`, `ThreadSummary`, …); `sanitize`, `renderBody`, `foldQuotes`, previews, address and date formatting. No framework. |
| `eml.js/react` | `<Thread>`, `<ThreadList>`, `<MessageBody>`, `<Addresses>`, `<Attachments>`, `useExpanded`. React and `@floating-ui/react` are (optional) peer dependencies. |
| `eml.js/react/styles.css` | Styles for the React components, themed with `--eml-*` variables. |
| `eml.js/parse` | `parseEml(raw, { id })`: `.eml` → `Message`, via [postal-mime]; runs in browsers, Node and Cloudflare Workers. |

Components take data as props (a `Thread`, plus functions to load bodies and build links), so any host can serve threads: [eml]'s own server (`eml web`), or e.g. a Cloudflare Worker over D1 and R2.

```tsx
import { Thread } from 'eml.js/react'
import 'eml.js/react/styles.css'

<Thread
  thread={thread}
  loadBody={m => fetch(`/api/messages/${m.id}`).then(r => r.json())}
  messageHref={m => `/m/${m.id}`}
/>
```

## Safety

Sender HTML is untrusted, and readers are usually signed in to the host. `sanitize` (DOMPurify) removes scripts, event handlers, forms and frames, prefixes `id`s so they can't clobber page globals, and blocks remote images and backgrounds (including in stylesheets) until the reader asks: a loaded image tells the sender who read the message, and when. `renderBody` puts the result in a shadow root, so the email's styles and the page's can't reach each other. Links open in a new tab without a referrer.

## Wire format

Defined by [`schema/thread.schema.json`] and mirrored by this package's types; eml's Python server emits the same (shared fixtures hold the two equal). Message content is as sent: nothing is redacted or rewritten. Which messages a reader sees is up to the host. A message's `html` / `text` may be omitted from a thread and loaded on demand (`Body`).

## Install

Pin a build from the `dist/eml.js` branch by SHA. For `eml.js/react`, also install its peers:

```bash
pnpm add github:runsascoded/eml#<dist-sha>
pnpm add react react-dom @floating-ui/react  # for eml.js/react
```

### Developing against a local clone (`pds l eml.js`)

A local link imports this package's `src/*.ts`, which resolve their peers from this package's own `node_modules` (its dev dependencies). To keep one copy of each in the host:

- Vite: `resolve: { dedupe: ['react', 'react-dom', '@floating-ui/react'] }` (one React at runtime).
- `tsc`: map the peers to the host's copies in `compilerOptions.paths` (e.g. `"react": ["./node_modules/react"]`, likewise `react-dom` and `@floating-ui/react`); otherwise two `@types/react` (and `csstype`) versions can collide.

A published build needs neither: its `.d.ts` files import the peers.

### Previews on a server

`bodyPreview` needs a DOM (`DOMParser`). A host that stores previews server-side (so threads can omit bodies) can compute them in Python with eml's `eml.preview.body_preview(html, text)`, which follows the same rules (shared fixtures hold the two equal), and serve them as `Message.snippet`.

[eml]: https://github.com/runsascoded/eml
[`schema/thread.schema.json`]: https://github.com/runsascoded/eml/blob/main/schema/thread.schema.json
[postal-mime]: https://github.com/postalsys/postal-mime
