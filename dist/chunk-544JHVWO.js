import DOMPurify from 'dompurify';

// src/types.ts
function hasBody(message) {
  return message.html !== void 0 || message.text !== void 0;
}

// src/text.ts
var HISTORY_RES = [
  /^\s*-{2,}\s*Forwarded message\s*-{2,}/im,
  // Gmail, Superhuman
  /^\s*-{2,}\s*Original Message\s*-{2,}/im,
  // Outlook (older), Yahoo
  /^\s*Begin forwarded message:/im,
  // Apple Mail
  /^\s*On\s.{8,250}?\bwrote:/ims,
  // Gmail, Apple Mail reply attribution (may wrap onto a second line)
  /^\s*From:\s.{1,250}?\n\s*(Sent|Date):\s/im,
  // Outlook reply/forward header
  /^\s*>/m
  // plain-text quoting
];
var FORWARD_MARKER_RE = /^\s*(-{2,}\s*Forwarded message\s*-{2,}|Begin forwarded message:)/i;
var HEADER_LINE_RE = /^\s*(From|Date|Sent|Subject|To|Cc):/i;
function ownText(text) {
  const cut = Math.min(...HISTORY_RES.map((re) => text.search(re)).filter((i) => i >= 0), text.length);
  return text.slice(0, cut);
}
function forwardedText(text) {
  const lines = text.split("\n");
  const marker = lines.findIndex((line) => FORWARD_MARKER_RE.test(line));
  if (marker < 0) return "";
  let i = marker + 1;
  while (i < lines.length && (HEADER_LINE_RE.test(lines[i]) || !lines[i].trim())) i++;
  return lines.slice(i).join("\n");
}
var squash = (s) => s.replace(/\s+/g, " ").trim();
function previewText(text, max = 200) {
  const own = squash(ownText(text));
  return (own || squash(ownText(forwardedText(text))) || squash(text)).slice(0, max);
}
var ATTRIBUTION_RE = /^\s*On\s.{8,250}?\bwrote:\s*$/i;
function startsReplyHistory(lines, i) {
  const line = lines[i];
  const next = lines[i + 1];
  if (/^\s*>/.test(line) || /^\s*-{2,}\s*Original Message\s*-{2,}/i.test(line)) return true;
  if (/^\s*On\s/i.test(line) && (ATTRIBUTION_RE.test(line) || next !== void 0 && ATTRIBUTION_RE.test(`${line} ${next}`))) return true;
  return /^\s*From:\s/i.test(line) && next !== void 0 && /^\s*(Sent|Date):\s/i.test(next);
}
function splitQuoted(text) {
  const lines = text.split("\n");
  for (let i = 0; i < lines.length; i++) {
    if (FORWARD_MARKER_RE.test(lines[i])) {
      while (i + 1 < lines.length && (HEADER_LINE_RE.test(lines[i + 1]) || !lines[i + 1].trim())) i++;
      continue;
    }
    if (startsReplyHistory(lines, i)) {
      const own = lines.slice(0, i).join("\n");
      return own.trim() ? { own, quoted: lines.slice(i).join("\n") } : { own: text, quoted: null };
    }
  }
  return { own: text, quoted: null };
}
var FORBID_TAGS = ["form", "input", "button", "textarea", "select", "link", "meta", "base", "iframe", "object", "embed"];
var REMOTE_RE = /^\s*(https?:)?\/\//i;
var REMOTE_SRCSET_RE = /(^|,)\s*(https?:)?\/\//i;
var REMOTE_URL_RE = /url\(\s*(['"]?)\s*(https?:)?\/\/[^)]*\)/gi;
var REMOTE_IMPORT_RE = /@import\s+(url\()?\s*['"]?\s*(https?:)?\/\/[^;]*;?/gi;
var IMAGE_SET_RE = /(?:-webkit-)?image-set\((?:[^()]|\([^()]*\))*\)/gi;
var REMOTE_STRING_RE = /['"]\s*(https?:)?\/\//i;
var SVG_LOADERS = /* @__PURE__ */ new Set(["image", "use", "feimage"]);
function hoistHeadStyles(html) {
  if (!/<head[\s>]/i.test(html) || !/<style[\s>]/i.test(html)) return html;
  const doc = new DOMParser().parseFromString(html, "text/html");
  const styles = doc.head.querySelectorAll("style");
  if (!styles.length) return html;
  doc.body.prepend(...styles);
  return doc.body.innerHTML;
}
function sanitize(html, { remote = false, cid } = {}) {
  let blocked = 0;
  const css = (s) => remote ? s : s.replace(REMOTE_IMPORT_RE, () => {
    blocked++;
    return "";
  }).replace(IMAGE_SET_RE, (m) => REMOTE_STRING_RE.test(m) || /url\(\s*['"]?\s*(https?:)?\/\//i.test(m) ? (blocked++, "none") : m).replace(REMOTE_URL_RE, () => {
    blocked++;
    return "none";
  });
  const purify = DOMPurify();
  purify.addHook("uponSanitizeElement", (node) => {
    if (node.nodeName === "STYLE" && node.textContent) node.textContent = css(node.textContent);
  });
  purify.addHook("uponSanitizeAttribute", (node, data) => {
    const name = data.attrName;
    if (cid && name === "src" && /^\s*cid:/i.test(data.attrValue)) {
      const url = cid(decodeURIComponent(data.attrValue.trim().slice(4)));
      if (url) data.attrValue = url;
      return;
    }
    if (remote) return;
    const loads = name === "src" || name === "background" || name === "poster" || (name === "href" || name === "xlink:href") && SVG_LOADERS.has(node.nodeName.toLowerCase());
    if (loads && REMOTE_RE.test(data.attrValue)) {
      blocked++;
      data.keepAttr = false;
    } else if (name === "srcset" && REMOTE_SRCSET_RE.test(data.attrValue)) {
      blocked++;
      data.keepAttr = false;
    } else if (name === "style") data.attrValue = css(data.attrValue);
  });
  purify.addHook("afterSanitizeAttributes", (node) => {
    if (node.nodeName === "A") {
      node.setAttribute("target", "_blank");
      node.setAttribute("rel", "noopener noreferrer nofollow");
    }
  });
  const clean = purify.sanitize(hoistHeadStyles(html), { FORBID_TAGS, SANITIZE_NAMED_PROPS: true, FORCE_BODY: true });
  return { html: clean, blocked };
}

// src/fold.ts
var QUOTE_SELECTOR = ".gmail_quote, blockquote[type='cite'], [id$='divRplyFwdMsg'], [id$='appendonsend'], [id*='yahoo_quoted']";
var FORWARD_RE = /-{2,}\s*Forwarded message\s*-{2,}|Begin forwarded message:/i;
var ATTRIBUTION_RE2 = /^\s*On\s.{8,250}?\bwrote:\s*$/is;
var isOutlookDivider = (el) => /(divRplyFwdMsg|appendonsend)$/.test(el.id);
function textBefore(el, limit = 400) {
  let out = "";
  for (let node = el; node && out.length < limit; node = node.parentNode) {
    for (let sib = node.previousSibling; sib && out.length < limit; sib = sib.previousSibling) out = (sib.textContent ?? "") + out;
  }
  return out.slice(-limit);
}
function isForward(el) {
  const before = textBefore(el);
  const marker = before.search(FORWARD_RE);
  if (marker >= 0 && !/\bwrote:/.test(before.slice(marker))) return true;
  const head = (el.textContent ?? "").slice(0, 400);
  return /^\s*(-{2,}\s*Forwarded message|Begin forwarded message)/i.test(head) || isOutlookDivider(el) && /Subject:\s*(FW|Fwd?):/i.test(head);
}
function fold(first2, label, rest) {
  const doc = first2.ownerDocument;
  const details = doc.createElement("details");
  details.className = "fold";
  const summary = doc.createElement("summary");
  summary.textContent = label;
  first2.replaceWith(details);
  details.append(summary, first2);
  if (rest) while (details.nextSibling) details.append(details.nextSibling);
  return details;
}
function foldQuotes(root, label = "\u2022 \u2022 \u2022  quoted text") {
  let folds = 0;
  let forwards = 0;
  root.querySelectorAll(QUOTE_SELECTOR).forEach((q) => {
    if (q.closest("details.fold")) return;
    if (isForward(q)) {
      forwards++;
      return;
    }
    fold(q, label, isOutlookDivider(q));
    folds++;
  });
  if (folds || forwards) return folds;
  for (const el of root.querySelectorAll("div, p")) {
    if (el.children.length === 0 && ATTRIBUTION_RE2.test(el.textContent ?? "")) {
      fold(el, label, true);
      return 1;
    }
  }
  return 0;
}

// src/preview.ts
var BLOCKS = "address, blockquote, div, dl, dt, dd, h1, h2, h3, h4, h5, h6, hr, li, ol, p, pre, section, table, tr, ul";
function htmlText(html, dropQuotes) {
  const doc = new DOMParser().parseFromString(html, "text/html");
  doc.querySelectorAll("style, script, head, title, .gmail_signature").forEach((el) => el.remove());
  if (dropQuotes) doc.querySelectorAll(".gmail_quote, blockquote[type='cite'], [id*='yahoo_quoted']").forEach((el) => {
    if (!isForward(el)) el.remove();
  });
  doc.querySelectorAll("br").forEach((br) => br.replaceWith("\n"));
  doc.querySelectorAll(BLOCKS).forEach((el) => {
    el.before("\n");
    el.after("\n");
  });
  return doc.body?.textContent ?? "";
}
function bodyPreview(body, max = 200) {
  if (!body.html) return previewText(body.text ?? "", max);
  return previewText(htmlText(body.html, true), max) || previewText(htmlText(body.html, false), max);
}
function messagePreview(message, max = 200) {
  if (message.snippet !== void 0) return message.snippet.slice(0, max);
  return hasBody(message) ? bodyPreview({ html: message.html ?? null, text: message.text ?? null }, max) : "";
}

// src/render.ts
var PAPER_CSS = `
:host { display: block; padding: 12px 14px; border-radius: 8px; background: #fff; color: #222; color-scheme: light; font: 15px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; overflow-wrap: anywhere; }
.body { max-width: 100%; overflow-x: auto; }
img { max-width: 100%; height: auto; }
table { max-width: 100%; }
a { color: #1268bd; }
pre.text { white-space: pre-wrap; font: inherit; margin: 0; }
p.empty { color: #66717d; font-style: italic; margin: 0; }
details.fold > summary { cursor: pointer; color: #66717d; font-size: 13px; list-style: none; margin: 8px 0; }
details.fold > summary::-webkit-details-marker { display: none; }
blockquote { margin: 0 0 0 8px; padding-left: 10px; border-left: 2px solid #d6dce2; }
`;
var DARK_CSS = `
:host { background: #1e1f22; color: #e6e6e6; color-scheme: dark; }
.body *, .body *::before, .body *::after { color: #e6e6e6 !important; border-color: #555 !important; }
.body a, .body a * { color: #6cb6ff !important; }
.body table, .body tr, .body td, .body th, .body div, .body span, .body p { background-color: transparent !important; }
.body blockquote, .body blockquote *, .body .gmail_quote, .body .gmail_quote * { color: #9a9a9a !important; }
p.empty, details.fold > summary { color: #9a9a9a; }
blockquote { border-left-color: #555; }
`;
var prefersDark = () => typeof matchMedia === "function" && matchMedia("(prefers-color-scheme: dark)").matches;
function renderBody(host, content, { theme = "paper", dark, foldLabel = "\u2022 \u2022 \u2022  quoted text" } = {}) {
  const root = host.shadowRoot ?? host.attachShadow({ mode: "open" });
  const css = theme === "adaptive" && (dark ?? prefersDark()) ? PAPER_CSS + DARK_CSS : PAPER_CSS;
  const doc = host.ownerDocument;
  root.innerHTML = `<style>${css}</style>`;
  if (content.html !== null) {
    const body = doc.createElement("div");
    body.className = "body";
    body.innerHTML = content.html;
    root.append(body);
    foldQuotes(body, foldLabel);
  } else if (content.text !== null) {
    const { own, quoted } = splitQuoted(content.text);
    root.append(pre(doc, own));
    if (quoted !== null) {
      const details = doc.createElement("details");
      details.className = "fold";
      const summary = doc.createElement("summary");
      summary.textContent = foldLabel;
      details.append(summary, pre(doc, quoted));
      root.append(details);
    }
  } else {
    const empty = doc.createElement("p");
    empty.className = "empty";
    empty.textContent = "(no content)";
    root.append(empty);
  }
  return root;
}
function pre(doc, text) {
  const el = doc.createElement("pre");
  el.className = "text";
  el.textContent = text;
  return el;
}

// src/address.ts
function displayName(a) {
  return a.name?.trim() || a.addr?.trim() || "(unknown)";
}
function formatAddress(a) {
  const name = a.name?.trim();
  const addr = a.addr?.trim();
  return name && addr ? `${name} <${addr}>` : name || addr || "";
}
function initials(a) {
  const base = a.name?.trim() || a.addr?.split("@")[0]?.trim() || "";
  const words = base.split(/\s+/).filter((w) => /\p{L}/u.test(w));
  if (words.length >= 2) return (first(words[0]) + first(words[words.length - 1])).toUpperCase();
  return [...words[0] ?? base].filter((c) => /[\p{L}\p{N}]/u.test(c)).slice(0, 2).join("").toUpperCase() || "?";
}
var first = (word) => [...word].find((c) => /\p{L}/u.test(c)) ?? "";
function splitList(header) {
  const parts = [];
  let cur = "";
  let quoted = false;
  let angled = false;
  for (let i = 0; i < header.length; i++) {
    const c = header[i];
    if (quoted && c === "\\") {
      cur += c + (header[++i] ?? "");
      continue;
    }
    if (c === '"') quoted = !quoted;
    else if (!quoted && c === "<") angled = true;
    else if (!quoted && c === ">") angled = false;
    else if (!quoted && !angled && c === ",") {
      parts.push(cur);
      cur = "";
      continue;
    }
    cur += c;
  }
  return [...parts, cur].map((p) => p.trim()).filter(Boolean);
}
var NAMED_RE = /^(?:"((?:[^"\\]|\\.)*)"|([^<]*?))\s*<([^<>]*)>$/;
function parseAddressList(header) {
  if (!header) return [];
  return splitList(header).map((part) => {
    const m = part.match(NAMED_RE);
    if (!m) return { name: null, addr: part };
    const [, quoted, bare, addr] = m;
    const name = (quoted?.replace(/\\(.)/g, "$1") ?? bare ?? "").trim();
    return { name: name || null, addr: addr.trim() || null };
  });
}

// src/date.ts
var DAY = 24 * 60 * 60 * 1e3;
function daysBetween(then, now, timeZone) {
  const day = (d) => {
    const [y, m, dd] = new Intl.DateTimeFormat("en-CA", { timeZone, year: "numeric", month: "2-digit", day: "2-digit" }).format(d).split("-").map(Number);
    return Date.UTC(y, m - 1, dd);
  };
  return Math.round((day(now) - day(then)) / DAY);
}
function formatShortDate(iso, { now = /* @__PURE__ */ new Date(), locale, timeZone } = {}) {
  const date = new Date(iso);
  const days = daysBetween(date, now, timeZone);
  if (days === 0) return date.toLocaleTimeString(locale, { timeZone, hour: "numeric", minute: "2-digit" });
  if (days === 1) return "Yesterday";
  if (days > 1 && days < 7) return date.toLocaleDateString(locale, { timeZone, weekday: "short" });
  const year = (d) => d.toLocaleDateString("en-US", { timeZone, year: "numeric" });
  const sameYear = year(date) === year(now);
  return date.toLocaleDateString(locale, { timeZone, month: "short", day: "numeric", ...sameYear ? {} : { year: "numeric" } });
}
function formatFullDate(iso, { locale, timeZone } = {}) {
  return new Date(iso).toLocaleString(locale, { timeZone, dateStyle: "medium", timeStyle: "short" });
}

// src/format.ts
function formatBytes(bytes) {
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KB", "MB", "GB", "TB"];
  let n = bytes / 1024;
  let i = 0;
  while (n >= 1024 && i < units.length - 1) {
    n /= 1024;
    i++;
  }
  return `${n.toFixed(1)} ${units[i]}`;
}
function avatarHue(a) {
  const key = (a.addr ?? a.name ?? "").toLowerCase();
  let h = 0;
  for (const c of key) h = h * 31 + c.codePointAt(0) >>> 0;
  return h % 360;
}
function shortName(a) {
  const name = a.name?.trim();
  if (name) return name.split(/\s+/)[0].replace(/^["']|[,"']$/g, "");
  return a.addr?.split("@")[0] ?? displayName(a);
}

export { DARK_CSS, PAPER_CSS, QUOTE_SELECTOR, avatarHue, bodyPreview, displayName, foldQuotes, formatAddress, formatBytes, formatFullDate, formatShortDate, forwardedText, hasBody, initials, isForward, messagePreview, ownText, parseAddressList, previewText, renderBody, sanitize, shortName, splitQuoted };
//# sourceMappingURL=chunk-544JHVWO.js.map
//# sourceMappingURL=chunk-544JHVWO.js.map