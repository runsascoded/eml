# eml.js

Render, browse and embed email threads.

- **`eml.js`** (core, no framework): the thread wire format (`Thread`, `Message`, `Address`, `Attachment`, `Body`); sanitizing, quote folding and previews are coming next (see [`specs/toolkit.md`]).
- **`eml.js/react`** (planned): `<Thread>` and related components; React is an optional peer dependency.
- **`eml.js/parse`** (planned): `.eml` → `Message`, via [postal-mime], for browsers and Workers.

Components take data as props (a `Thread`, plus functions to load bodies and build links), so any host can serve threads: [eml]'s own server (`eml serve`), or e.g. a Cloudflare Worker over D1.

## Wire format

Defined by [`schema/thread.schema.json`] and mirrored by this package's types. Message content is as sent: nothing is redacted or rewritten. Which messages a reader sees is up to the host. A message's `html` / `text` may be omitted from a thread and loaded on demand (`Body`).

## Install

Pin a build from the `dist/eml.js` branch by SHA:

```bash
pnpm add github:runsascoded/eml#<dist-sha>
```

[eml]: https://github.com/runsascoded/eml
[`specs/toolkit.md`]: https://github.com/runsascoded/eml/blob/main/specs/toolkit.md
[`schema/thread.schema.json`]: https://github.com/runsascoded/eml/blob/main/schema/thread.schema.json
[postal-mime]: https://github.com/postalsys/postal-mime
