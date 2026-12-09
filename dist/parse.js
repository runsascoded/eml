import PostalMime, { addressParser } from 'postal-mime';

// src/parse.ts
var MSG_ID_RE = /<[^<>\s]+>/g;
var VIA_RE = /^'?(.*?)'? via .+$/;
var CID_RE = /cid:([^"'\s>)]+)/gi;
var EPOCH = "1970-01-01T00:00:00Z";
var isGroup = (addr) => !!addr && addr.toLowerCase().endsWith("@googlegroups.com");
function addresses(list) {
  return (list ?? []).flatMap((a) => a.group ?? [a]).map((a) => ({ name: a.name || null, addr: a.address || null })).filter((a) => a.name || a.addr);
}
function isoUtc(value) {
  if (!value) return null;
  const d = new Date(value.trim());
  return isNaN(d.getTime()) ? null : d.toISOString().replace(/\.\d{3}Z$/, "Z");
}
var body = (s) => s === void 0 ? null : s.replace(/\r\n/g, "\n").trimEnd();
var byteLength = (content) => typeof content === "string" ? new TextEncoder().encode(content).byteLength : content.byteLength;
async function parseEml(raw, { id, fallbackDate }) {
  const email = await PostalMime.parse(raw, { attachmentEncoding: "arraybuffer" });
  const header = (key) => email.headers.find((h) => h.key === key)?.value;
  let from = addresses(email.from ? [email.from] : [])[0] ?? { name: null, addr: null };
  const via = VIA_RE.exec(from.name ?? "");
  if (via || isGroup(from.addr)) {
    const originalHeader = header("x-original-from");
    const original = originalHeader ? addresses(addressParser(originalHeader))[0] : void 0;
    const alt = header("x-original-sender")?.trim();
    if (original?.addr && !isGroup(original.addr)) from = original;
    else if (isGroup(from.addr) && alt && !isGroup(alt)) from = { name: via ? via[1] : from.name, addr: alt };
  }
  const received = header("received");
  const sentAt = isoUtc(header("date")) ?? isoUtc(received?.split(";").pop()) ?? fallbackDate ?? EPOCH;
  const html = body(email.html);
  const referenced = new Set([...(html ?? "").matchAll(CID_RE)].map((m) => m[1]));
  const attachments = email.attachments.filter((a) => a.filename).map((a) => {
    const att = { name: a.filename, size: byteLength(a.content), contentType: a.mimeType };
    const cid = a.contentId?.trim().replace(/^<|>$/g, "");
    if (cid) {
      att.contentId = cid;
      if (referenced.has(cid)) att.inline = true;
    }
    return att;
  });
  const messageId = header("message-id")?.trim();
  const bcc = addresses(email.bcc);
  const inReplyTo = header("in-reply-to")?.trim();
  const references = header("references")?.match(MSG_ID_RE);
  return {
    id,
    ...messageId ? { messageId } : {},
    sentAt,
    from,
    to: addresses(email.to),
    cc: addresses(email.cc),
    ...bcc.length ? { bcc } : {},
    subject: header("subject") === void 0 ? null : (email.subject ?? "").replace(/\s*\r?\n\s+/g, " ").trim(),
    html,
    text: body(email.text),
    attachments,
    ...inReplyTo ? { inReplyTo: inReplyTo.match(MSG_ID_RE)?.[0] ?? inReplyTo } : {},
    ...references?.length ? { references: [...references] } : {}
  };
}

export { parseEml };
//# sourceMappingURL=parse.js.map
//# sourceMappingURL=parse.js.map