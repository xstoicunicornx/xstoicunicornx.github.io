import MarkdownIt from 'markdown-it'
import { h } from 'vue'
import { taskLists } from './tasks.js'

// Renders Markdown read from GitHub, which can be newer than the build, as
// Vue nodes. Raw HTML is shown as text rather than run, since the page holds
// the GitHub token. Like VitePress, external links open in a new tab.
//
// Task list items ("- [ ] text") get a checkbox, as on GitHub.
const md = new MarkdownIt({ html: false, linkify: true })
md.use(taskLists)

// Renders `text` to a list of Vue nodes.
//   refLink(url): a node for a bare URL, such as a GitHub issue link, or
//     null to show it as a plain link.
//   onToggle(line, checked): called when a task's checkbox is clicked. The
//     checkbox does not change until the caller renders new text. Without
//     it, or with `disabled`, checkboxes cannot be clicked.
export function renderMarkdown(text, { refLink = () => null, onToggle = null, disabled = false } = {}) {
  const options = { refLink, onToggle, disabled }
  return renderTokens(md.parse(text, {}), options)
}

function renderTokens(tokens, options) {
  const root = { children: [] }
  const stack = [root]
  for (const token of tokens) {
    const parent = stack[stack.length - 1]
    if (token.nesting === 1) {
      stack.push({ token, children: [] })
    } else if (token.nesting === -1) {
      const { token: open, children } = stack.pop()
      stack[stack.length - 1].children.push(...renderElement(open, children, options))
    } else {
      parent.children.push(...renderLeaf(token, options))
    }
  }
  return root.children
}

function renderElement(token, children, options) {
  // Paragraphs in tight lists are hidden; their content goes straight in the item.
  if (token.hidden) return children
  if (token.type === 'link_open') {
    const href = token.attrGet('href')
    if (token.markup === 'linkify') {
      const node = options.refLink(href)
      if (node) return [node]
    }
    const attrs = attrsOf(token)
    if (/^https?:\/\//.test(href)) Object.assign(attrs, { target: '_blank', rel: 'noreferrer' })
    return [h('a', attrs, children)]
  }
  return [h(token.tag, attrsOf(token), children)]
}

function renderLeaf(token, options) {
  switch (token.type) {
    case 'inline':
      return renderTokens(token.children, options)
    case 'text':
    case 'html_inline':
    case 'html_block':
      return [token.content]
    case 'softbreak':
      return ['\n']
    case 'hardbreak':
      return [h('br')]
    case 'code_inline':
      return [h('code', attrsOf(token), token.content)]
    case 'code_block':
      return [h('pre', h('code', token.content))]
    case 'fence': {
      const lang = token.info.trim().split(/\s+/)[0]
      return [h('pre', h('code', lang ? { class: `language-${lang}` } : {}, token.content))]
    }
    case 'image':
      return [h('img', { ...attrsOf(token), alt: md.renderer.renderInlineAsText(token.children, md.options, {}) })]
    case 'task_checkbox':
      return [renderCheckbox(token.meta, options)]
    default:
      return token.tag ? [h(token.tag, attrsOf(token))] : []
  }
}

function renderCheckbox({ checked, line }, { onToggle, disabled }) {
  return h('input', {
    type: 'checkbox',
    class: 'task-list-checkbox',
    checked,
    disabled: !onToggle || disabled,
    onClick: (event) => {
      event.preventDefault()
      onToggle?.(line, !checked)
    }
  })
}

function attrsOf(token) {
  return Object.fromEntries(token.attrs ?? [])
}
