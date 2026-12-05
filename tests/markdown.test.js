import { test } from 'node:test'
import assert from 'node:assert/strict'
import { renderMarkdown } from '../.vitepress/theme/markdown.js'

test('external links open in a new tab, others do not', () => {
  assert.equal(
    renderMarkdown('[a](https://x.example) [b](/items/2)'),
    '<p><a href="https://x.example" target="_blank" rel="noreferrer">a</a> <a href="/items/2">b</a></p>\n'
  )
})

test('raw HTML is shown as text', () => {
  assert.equal(renderMarkdown('<img src=x onerror=alert(1)>'), '<p>&lt;img src=x onerror=alert(1)&gt;</p>\n')
})
