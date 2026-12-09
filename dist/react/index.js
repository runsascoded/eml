import { messagePreview, displayName, formatShortDate, formatFullDate, initials, avatarHue, hasBody, sanitize, renderBody, formatBytes, shortName } from '../chunk-544JHVWO.js';
import { createContext, memo, useMemo, useState, useEffect, useContext, useRef, useLayoutEffect, useCallback } from 'react';
import { useFloating, autoUpdate, offset, flip, shift, useInteractions, useHover, safePolygon, useFocus, useDismiss, useRole, FloatingPortal } from '@floating-ui/react';
import { jsxs, jsx, Fragment } from 'react/jsx-runtime';

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}
function AddressChip({ address, full, dark }) {
  const [open, setOpen] = useState(false);
  const [copied, setCopied] = useState(false);
  const { refs, floatingStyles, context } = useFloating({
    open,
    onOpenChange: setOpen,
    placement: "bottom-start",
    middleware: [offset(6), flip(), shift({ padding: 8 })],
    whileElementsMounted: autoUpdate
  });
  const { getReferenceProps, getFloatingProps } = useInteractions([
    useHover(context, { delay: { open: 200, close: 100 }, handleClose: safePolygon() }),
    useFocus(context, { visibleOnly: false }),
    useDismiss(context),
    useRole(context, { role: "tooltip" })
  ]);
  const onCopy = async (e) => {
    e.stopPropagation();
    if (address.addr && await copy(address.addr)) {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    }
  };
  const name = displayName(address);
  return /* @__PURE__ */ jsxs(Fragment, { children: [
    /* @__PURE__ */ jsxs("span", { ref: refs.setReference, className: "eml-address", tabIndex: 0, ...getReferenceProps({ onClick: (e) => e.stopPropagation() }), children: [
      /* @__PURE__ */ jsx("span", { className: "eml-address-name", children: name }),
      full && address.addr && address.name && /* @__PURE__ */ jsx("span", { className: "eml-address-addr", children: ` <${address.addr}>` })
    ] }),
    open && /* @__PURE__ */ jsx(FloatingPortal, { children: /* @__PURE__ */ jsxs("div", { ref: refs.setFloating, style: floatingStyles, className: "eml-tooltip", "data-eml-dark": dark || void 0, ...getFloatingProps(), children: [
      address.name && /* @__PURE__ */ jsx("span", { className: "eml-tooltip-name", children: address.name }),
      address.addr && /* @__PURE__ */ jsx("span", { className: "eml-tooltip-addr", children: address.name ? `<${address.addr}>` : address.addr }),
      address.addr && /* @__PURE__ */ jsx("button", { type: "button", className: "eml-tooltip-copy", "aria-label": `Copy ${address.addr}`, onClick: onCopy, children: copied ? "\u2713" : "\u29C9" })
    ] }) })
  ] });
}
function Addresses({ label, addresses, full, dark }) {
  if (addresses.length === 0) return null;
  return /* @__PURE__ */ jsxs("div", { className: "eml-addresses", "data-full": full || void 0, children: [
    /* @__PURE__ */ jsx("span", { className: "eml-addresses-label", children: label }),
    /* @__PURE__ */ jsx("span", { className: "eml-addresses-list", children: addresses.map((a, i) => /* @__PURE__ */ jsxs("span", { className: "eml-addresses-item", children: [
      /* @__PURE__ */ jsx(AddressChip, { address: a, full, dark }),
      i < addresses.length - 1 && ", "
    ] }, i)) })
  ] });
}
function Attachments({ attachments, href }) {
  if (attachments.length === 0) return null;
  return /* @__PURE__ */ jsx("ul", { className: "eml-attachments", children: attachments.map((a, i) => {
    const url = href?.(a) ?? a.url;
    const thumb = a.thumbnailUrl ?? (url && a.contentType?.startsWith("image/") ? url : void 0);
    const content = /* @__PURE__ */ jsxs(Fragment, { children: [
      thumb ? /* @__PURE__ */ jsx("img", { className: "eml-attachment-thumb", src: thumb, alt: "", loading: "lazy" }) : /* @__PURE__ */ jsx("span", { className: "eml-attachment-icon", "aria-hidden": true, children: "\u{1F4C4}" }),
      /* @__PURE__ */ jsxs("span", { className: "eml-attachment-info", children: [
        /* @__PURE__ */ jsx("span", { className: "eml-attachment-name", children: a.name }),
        a.size !== void 0 && /* @__PURE__ */ jsx("span", { className: "eml-attachment-size", children: formatBytes(a.size) })
      ] })
    ] });
    return /* @__PURE__ */ jsx("li", { children: url ? /* @__PURE__ */ jsx("a", { className: "eml-attachment", href: url, target: "_blank", rel: "noopener noreferrer", children: content }) : /* @__PURE__ */ jsx("span", { className: "eml-attachment", children: content }) }, i);
  }) });
}
function Avatar({ address }) {
  return /* @__PURE__ */ jsx("span", { className: "eml-avatar", style: { "--eml-avatar-hue": avatarHue(address) }, title: displayName(address), "aria-hidden": true, children: initials(address) });
}
function defaultExpanded(thread, linkedId) {
  const ids = /* @__PURE__ */ new Set();
  const last = thread.messages[thread.messages.length - 1];
  if (last) ids.add(last.id);
  if (linkedId && thread.messages.some((m) => m.id === linkedId)) ids.add(linkedId);
  return ids;
}
function useExpanded(thread, { expanded, onExpandedChange, linkedId } = {}) {
  const initial = useMemo(() => defaultExpanded(thread, linkedId), [thread, linkedId]);
  const [internal, setInternal] = useState(null);
  const own = internal?.threadId === thread.id ? internal.ids : null;
  const open = expanded ?? own ?? initial;
  const latest = useRef(open);
  const rendered = useRef(open);
  if (rendered.current !== open) {
    rendered.current = open;
    latest.current = open;
  }
  const host = useRef({ controlled: expanded !== void 0, onExpandedChange, threadId: thread.id });
  host.current = { controlled: expanded !== void 0, onExpandedChange, threadId: thread.id };
  const set = useCallback((next) => {
    latest.current = next;
    const { controlled, onExpandedChange: onExpandedChange2, threadId } = host.current;
    if (!controlled) setInternal({ threadId, ids: next });
    onExpandedChange2?.(next);
  }, []);
  const toggle = useCallback((id) => {
    const next = new Set(latest.current);
    if (next.has(id)) next.delete(id);
    else next.add(id);
    set(next);
  }, [set]);
  return { open, toggle, set };
}
function useBody(message, load, cache) {
  const inline = useMemo(
    () => hasBody(message) ? { status: "ready", body: { html: message.html ?? null, text: message.text ?? null } } : null,
    [message]
  );
  const [loaded, setLoaded] = useState(null);
  useEffect(() => {
    if (inline) return;
    if (!load) {
      setLoaded({ id: message.id, state: { status: "error", error: new Error("This message has no body, and no `loadBody` was given") } });
      return;
    }
    let live = true;
    let promise = cache.get(message.id);
    if (!promise) {
      promise = load(message);
      cache.set(message.id, promise);
      promise.catch(() => cache.delete(message.id));
    }
    promise.then(
      (body) => {
        if (live) setLoaded({ id: message.id, state: { status: "ready", body } });
      },
      (error) => {
        if (live) setLoaded({ id: message.id, state: { status: "error", error: error instanceof Error ? error : new Error(String(error)) } });
      }
    );
    return () => {
      live = false;
    };
  }, [inline, load, cache, message]);
  return inline ?? (loaded?.id === message.id ? loaded.state : { status: "loading" });
}
function MessageBody({ body, resolveCid, theme, dark, foldLabel }) {
  const host = useRef(null);
  const [remote, setRemote] = useState(false);
  const clean = useMemo(() => body.html ? sanitize(body.html, { remote, cid: resolveCid }) : null, [body.html, remote, resolveCid]);
  useLayoutEffect(() => {
    if (host.current) renderBody(host.current, { html: clean?.html ?? null, text: body.text }, { theme, dark, foldLabel });
  }, [clean, body.text, theme, dark, foldLabel]);
  const blocked = clean?.blocked ?? 0;
  return /* @__PURE__ */ jsxs("div", { className: "eml-body", "data-eml-dark": dark || void 0, children: [
    blocked > 0 && /* @__PURE__ */ jsxs("button", { type: "button", className: "eml-load-remote", onClick: () => setRemote(true), children: [
      "Load ",
      blocked,
      " remote image",
      blocked === 1 ? "" : "s"
    ] }),
    /* @__PURE__ */ jsx("div", { ref: host, className: "eml-body-content" })
  ] });
}
var HostContext = createContext(null);
var useHostRef = () => useContext(HostContext);
var useHost = () => useHostRef().current;
var defaultAnchor = (message) => `m-${message.id}`;
function Thread(props) {
  const { thread, theme, dark, showHeader = true, className } = props;
  const { open, toggle, set } = useExpanded(thread, props);
  const threadId = thread.id;
  const cache = useMemo(() => /* @__PURE__ */ new Map(), [threadId]);
  const anchorId = props.anchorId ?? defaultAnchor;
  const host = useRef(null);
  host.current = { ...props, anchorId, cache };
  const { linkedId } = props;
  useEffect(() => {
    const { anchorId: anchorId2 } = host.current;
    const message = linkedId ? thread.messages.find((m) => m.id === linkedId) : void 0;
    if (message) document.getElementById(anchorId2(message))?.scrollIntoView?.({ block: "start" });
  }, [threadId, linkedId]);
  const n = thread.messages.length;
  return /* @__PURE__ */ jsx(HostContext.Provider, { value: host, children: /* @__PURE__ */ jsxs("div", { className: className ? `eml-thread ${className}` : "eml-thread", "data-eml-dark": dark || void 0, children: [
    showHeader && /* @__PURE__ */ jsxs("header", { className: "eml-thread-header", children: [
      /* @__PURE__ */ jsx("h1", { className: "eml-thread-subject", children: thread.subject || "(no subject)" }),
      /* @__PURE__ */ jsxs("span", { className: "eml-thread-count", children: [
        n,
        " message",
        n === 1 ? "" : "s"
      ] })
    ] }),
    n > 1 && /* @__PURE__ */ jsxs("div", { className: "eml-thread-controls", children: [
      /* @__PURE__ */ jsx("button", { type: "button", onClick: () => set(new Set(thread.messages.map((m) => m.id))), children: "Expand all" }),
      /* @__PURE__ */ jsx("button", { type: "button", onClick: () => set(/* @__PURE__ */ new Set()), children: "Collapse all" })
    ] }),
    /* @__PURE__ */ jsx("div", { className: "eml-messages", children: thread.messages.map((m) => /* @__PURE__ */ jsx(Message, { message: m, open: open.has(m.id), onToggle: toggle, theme, dark }, m.id)) })
  ] }) });
}
var Message = memo(function Message2({ message, open, onToggle, theme, dark }) {
  const host = useHost();
  const snippet = useMemo(() => messagePreview(message), [message]);
  const count = message.attachments.length;
  return /* @__PURE__ */ jsxs("article", { id: host.anchorId(message), className: "eml-message", "data-open": open || void 0, children: [
    /* @__PURE__ */ jsxs(
      "header",
      {
        className: "eml-message-header",
        role: "button",
        tabIndex: 0,
        "aria-expanded": open,
        onClick: () => onToggle(message.id),
        onKeyDown: (e) => {
          if (e.target === e.currentTarget && (e.key === "Enter" || e.key === " ")) {
            e.preventDefault();
            onToggle(message.id);
          }
        },
        children: [
          /* @__PURE__ */ jsx(Avatar, { address: message.from }),
          /* @__PURE__ */ jsxs("span", { className: "eml-message-summary", children: [
            /* @__PURE__ */ jsx("span", { className: "eml-sender", children: displayName(message.from) }),
            !open && /* @__PURE__ */ jsx("span", { className: "eml-snippet", children: snippet })
          ] }),
          !open && count > 0 && /* @__PURE__ */ jsx("span", { className: "eml-attachment-flag", title: `${count} attachment${count === 1 ? "" : "s"}`, children: "\u{1F4CE}" }),
          /* @__PURE__ */ jsx("time", { className: "eml-date", dateTime: message.sentAt, title: formatFullDate(message.sentAt, host.dateOptions), children: formatShortDate(message.sentAt, host.dateOptions) })
        ]
      }
    ),
    open && /* @__PURE__ */ jsx(OpenMessage, { message, theme, dark })
  ] });
});
function OpenMessage({ message, theme, dark }) {
  const host = useHost();
  const state = useBody(message, host.loadBody, host.cache);
  const [full, setFull] = useState(false);
  const [copied, setCopied] = useState(false);
  const href = host.messageHref?.(message);
  const attachments = state.status === "ready" && state.body.attachments ? state.body.attachments : message.attachments;
  const hostRef = useHostRef();
  const urlOf = useMemo(() => (a) => hostRef.current.attachmentHref?.(message, a) ?? a.url, [hostRef, message]);
  const resolveCid = useMemo(() => {
    const byCid = new Map(attachments.filter((a) => a.contentId).map((a) => [a.contentId, a]));
    return (cid) => {
      const a = byCid.get(cid);
      return a && urlOf(a);
    };
  }, [attachments, urlOf]);
  return /* @__PURE__ */ jsxs("div", { className: "eml-message-content", children: [
    /* @__PURE__ */ jsxs("div", { className: "eml-meta", children: [
      /* @__PURE__ */ jsxs("div", { className: "eml-meta-addresses", onClick: () => setFull((f) => !f), children: [
        /* @__PURE__ */ jsx(Addresses, { label: "From", addresses: [message.from], full, dark }),
        /* @__PURE__ */ jsx(Addresses, { label: "To", addresses: message.to, full, dark }),
        /* @__PURE__ */ jsx(Addresses, { label: "Cc", addresses: message.cc, full, dark }),
        /* @__PURE__ */ jsx(Addresses, { label: "Bcc", addresses: message.bcc ?? [], full, dark })
      ] }),
      /* @__PURE__ */ jsxs("div", { className: "eml-meta-row", children: [
        /* @__PURE__ */ jsx("time", { className: "eml-meta-date", dateTime: message.sentAt, children: formatFullDate(message.sentAt, host.dateOptions) }),
        /* @__PURE__ */ jsxs("span", { className: "eml-actions", children: [
          href !== void 0 && /* @__PURE__ */ jsx(
            "button",
            {
              type: "button",
              className: "eml-copy-link",
              onClick: () => {
                void navigator.clipboard.writeText(new URL(href, location.href).href).then(() => {
                  setCopied(true);
                  setTimeout(() => setCopied(false), 1500);
                });
              },
              children: copied ? "Link copied" : "Copy link"
            }
          ),
          host.actions?.(message)
        ] })
      ] })
    ] }),
    state.status === "loading" && /* @__PURE__ */ jsx("div", { className: "eml-status", role: "status", children: "Loading\u2026" }),
    state.status === "error" && /* @__PURE__ */ jsx("div", { className: "eml-status eml-error", role: "alert", children: state.error.message }),
    state.status === "ready" && /* @__PURE__ */ jsx(MessageBody, { body: state.body, resolveCid, theme, dark }),
    /* @__PURE__ */ jsx(Attachments, { attachments: attachments.filter((a) => !a.inline), href: urlOf })
  ] });
}
function participantsLabel(participants, max = 3) {
  if (participants.length === 0) return "(unknown)";
  if (participants.length === 1) return displayName(participants[0]);
  const names = participants.slice(0, max).map(shortName).join(", ");
  return participants.length > max ? `${names} \u2026` : names;
}
var plainClick = (e) => e.button === 0 && !e.metaKey && !e.ctrlKey && !e.shiftKey && !e.altKey;
function ThreadList({ threads, threadHref, onSelect, selectedId, hasMore, onLoadMore, loading, empty, dark, dateOptions }) {
  return /* @__PURE__ */ jsxs("div", { className: "eml-thread-list", "data-eml-dark": dark || void 0, children: [
    threads.length === 0 ? !loading && /* @__PURE__ */ jsx("p", { className: "eml-thread-list-empty", children: empty ?? "No threads." }) : /* @__PURE__ */ jsx("ol", { className: "eml-thread-rows", children: threads.map((t) => {
      const content = /* @__PURE__ */ jsxs(Fragment, { children: [
        /* @__PURE__ */ jsxs("span", { className: "eml-row-who", children: [
          /* @__PURE__ */ jsx("span", { className: "eml-row-names", children: participantsLabel(t.participants) }),
          t.count > 1 && /* @__PURE__ */ jsx("span", { className: "eml-row-count", children: t.count })
        ] }),
        /* @__PURE__ */ jsxs("span", { className: "eml-row-what", children: [
          /* @__PURE__ */ jsx("span", { className: "eml-row-subject", children: t.subject || "(no subject)" }),
          t.snippet && /* @__PURE__ */ jsx("span", { className: "eml-row-snippet", children: t.snippet })
        ] }),
        t.hasAttachments && /* @__PURE__ */ jsx("span", { className: "eml-attachment-flag", title: "Has attachments", children: "\u{1F4CE}" }),
        /* @__PURE__ */ jsx("time", { className: "eml-row-date", dateTime: t.lastAt, title: formatFullDate(t.lastAt, dateOptions), children: formatShortDate(t.lastAt, dateOptions) })
      ] });
      const href = threadHref?.(t);
      return /* @__PURE__ */ jsx("li", { className: "eml-row", "data-selected": t.id === selectedId || void 0, children: href !== void 0 ? /* @__PURE__ */ jsx("a", { className: "eml-row-link", href, onClick: (e) => {
        if (onSelect && plainClick(e)) {
          e.preventDefault();
          onSelect(t);
        }
      }, children: content }) : /* @__PURE__ */ jsx("button", { type: "button", className: "eml-row-link", onClick: () => onSelect?.(t), children: content }) }, t.id);
    }) }),
    loading && /* @__PURE__ */ jsx("p", { className: "eml-status", role: "status", children: "Loading\u2026" }),
    hasMore && !loading && /* @__PURE__ */ jsx("button", { type: "button", className: "eml-load-more", onClick: onLoadMore, children: "Load more" })
  ] });
}

export { AddressChip, Addresses, Attachments, Avatar, Message, MessageBody, Thread, ThreadList, defaultExpanded, participantsLabel, useBody, useExpanded };
//# sourceMappingURL=index.js.map
//# sourceMappingURL=index.js.map