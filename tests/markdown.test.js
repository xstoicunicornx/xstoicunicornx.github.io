import { test } from 'node:test'
import assert from 'node:assert/strict'
import MarkdownIt from 'markdown-it'
import { h } from 'vue'
import { renderToString } from 'vue/server-renderer'
import { renderMarkdown } from '../.vitepress/theme/markdown.js'
import { taskLists, toggleTaskLine } from '../.vitepress/theme/tasks.js'

const html = (text, options) => renderToString(h({ render: () => renderMarkdown(text, options) }))

test('external links open in a new tab, others do not', async () => {
  assert.equal(
    await html('[a](https://x.example) [b](/items/2)'),
    '<!--[--><p><a href="https://x.example" target="_blank" rel="noreferrer">a</a> <a href="/items/2">b</a></p><!--]-->'
  )
})

test('raw HTML is shown as text', async () => {
  assert.equal(
    await html('<img src=x onerror=alert(1)>'),
    '<!--[--><p>&lt;img src=x onerror=alert(1)&gt;</p><!--]-->'
  )
})

test('javascript: links are not links', async () => {
  assert.doesNotMatch(await html('[a](javascript:alert(1))'), /<a /)
})

test('bare URLs go through refLink, written links do not', async () => {
  const refLink = (url) => (url.includes('/pull/') ? h('b', url) : null)
  assert.equal(
    await html('https://github.com/o/r/pull/1 https://x.example [c](https://github.com/o/r/pull/2)', { refLink }),
    '<!--[--><p><b>https://github.com/o/r/pull/1</b> ' +
      '<a href="https://x.example" target="_blank" rel="noreferrer">https://x.example</a> ' +
      '<a href="https://github.com/o/r/pull/2" target="_blank" rel="noreferrer">c</a></p><!--]-->'
  )
})

test('task list items get checkboxes, disabled without onToggle', async () => {
  const out = await html('- [ ] one\n- [x] two\n- [X]\n- [] no\n- text [ ] no')
  assert.equal(
    out,
    '<!--[--><ul>' +
      '<li class="task-list-item"><input type="checkbox" class="task-list-checkbox" disabled>one</li>' +
      '<li class="task-list-item"><input type="checkbox" class="task-list-checkbox" checked disabled>two</li>' +
      '<li class="task-list-item"><input type="checkbox" class="task-list-checkbox" checked disabled></li>' +
      '<li>[] no</li>' +
      '<li>text [ ] no</li>' +
      '</ul><!--]-->'
  )
})

test('only the start of a list item is a task', async () => {
  assert.doesNotMatch(await html('[ ] not in a list\n\n- a\n\n  [ ] second paragraph'), /checkbox/)
})

test('clicking a checkbox reports its source line and new state', () => {
  const calls = []
  const nodes = renderMarkdown('intro\n\n- [ ] a\n  - [x] b', { onToggle: (...args) => calls.push(args) })
  const boxes = []
  const walk = (node) => {
    if (node?.type === 'input') boxes.push(node)
    if (Array.isArray(node?.children)) node.children.forEach(walk)
  }
  nodes.forEach(walk)
  assert.deepEqual(boxes.map((b) => b.props.disabled), [false, false])
  for (const box of boxes) box.props.onClick({ preventDefault() {} })
  assert.deepEqual(calls, [[2, true], [3, false]])

  const disabled = renderMarkdown('- [ ] a', { onToggle: () => {}, disabled: true })
  assert.equal(disabled[0].children[0].children[0].props.disabled, true)
})

test('taskLists renders disabled checkboxes as HTML for built pages', () => {
  assert.equal(
    new MarkdownIt().use(taskLists).render('- [ ] a\n- [x] b'),
    '<ul>\n<li class="task-list-item"><input type="checkbox" class="task-list-checkbox" disabled>a</li>\n' +
      '<li class="task-list-item"><input type="checkbox" class="task-list-checkbox" checked disabled>b</li>\n</ul>\n'
  )
})

test('toggleTaskLine flips only the task marker on that line', () => {
  const text = 'intro\n- [ ] a [x]\n  * [x] b\n> 1. [ ] c\n3) [X] d'
  assert.equal(toggleTaskLine(text, 1, true), 'intro\n- [x] a [x]\n  * [x] b\n> 1. [ ] c\n3) [X] d')
  assert.equal(toggleTaskLine(text, 2, false), 'intro\n- [ ] a [x]\n  * [ ] b\n> 1. [ ] c\n3) [X] d')
  assert.equal(toggleTaskLine(text, 3, true), 'intro\n- [ ] a [x]\n  * [x] b\n> 1. [x] c\n3) [X] d')
  assert.equal(toggleTaskLine(text, 4, false), 'intro\n- [ ] a [x]\n  * [x] b\n> 1. [ ] c\n3) [ ] d')
  assert.equal(toggleTaskLine(text, 0, true), null)
  assert.equal(toggleTaskLine(text, 9, true), null)
})
