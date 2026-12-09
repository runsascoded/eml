import { expect, test } from 'vitest'
import { sanitize } from '../src'

const LINK = 'target="_blank" rel="noopener noreferrer nofollow"'

test('scripts, event handlers, forms and frames are removed', () => {
  expect(sanitize('<p onclick="steal()">Hi<script>steal()</script></p><form action="/x"><input name="q"></form><iframe src="/x"></iframe>')).toEqual({
    html: '<p>Hi</p>',
    blocked: 0,
  })
})

test('links open in a new tab without referrer; javascript: hrefs are dropped', () => {
  expect(sanitize('<a href="https://x.example/page">x</a> <a href="javascript:alert(1)">y</a>').html).toBe(
    `<a href="https://x.example/page" ${LINK}>x</a> <a ${LINK}>y</a>`,
  )
})

test("ids are prefixed, so they can't clobber page globals", () => {
  expect(sanitize('<div id="divRplyFwdMsg">x</div>').html).toBe('<div id="user-content-divRplyFwdMsg">x</div>')
})

test('remote images and backgrounds are blocked and counted until allowed; data: images stay', () => {
  const html = '<img src="https://t.example/p.gif" alt="x"><img src="data:image/png;base64,AAAA"><img srcset="//t.example/a.png 1x"><div style="background: url(\'https://t.example/bg.png\') no-repeat">a</div>'
  expect(sanitize(html)).toEqual({
    html: '<img alt="x"><img src="data:image/png;base64,AAAA"><img><div style="background: none no-repeat">a</div>',
    blocked: 3,
  })
  expect(sanitize(html, { remote: true })).toEqual({
    html: '<img src="https://t.example/p.gif" alt="x"><img src="data:image/png;base64,AAAA"><img srcset="//t.example/a.png 1x"><div style="background: url(\'https://t.example/bg.png\') no-repeat">a</div>',
    blocked: 0,
  })
})

test('stylesheets are kept, including head styles, minus remote url()s, image-set()s and @imports', () => {
  const html = '<html><head><style>@import url("https://t.example/a.css"); p.MsoNormal { margin: 0; background: url(https://t.example/b.png); } .h { background-image: image-set("https://t.example/c.png" 1x); }</style></head><body><p class="MsoNormal">a</p></body></html>'
  expect(sanitize(html)).toEqual({
    html: '<style> p.MsoNormal { margin: 0; background: none; } .h { background-image: none; }</style><p class="MsoNormal">a</p>',
    blocked: 3,
  })
})

test("cid: images resolve to the host's URLs (not counted as remote); unknown cids are left alone", () => {
  const cid = (id: string) => id === 'logo123' ? 'https://files.example/att/logo.png' : undefined
  expect(sanitize('<img src="cid:logo123"><img src="cid:other">', { cid })).toEqual({
    html: '<img src="https://files.example/att/logo.png"><img src="cid:other">',
    blocked: 0,
  })
})

test('remote SVG image hrefs are blocked', () => {
  expect(sanitize('<svg><image href="https://t.example/i.png"></image></svg>')).toEqual({
    html: '<svg><image></image></svg>',
    blocked: 1,
  })
})
