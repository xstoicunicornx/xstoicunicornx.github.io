// Task list items in Markdown, like "- [ ] text".

const TASK_MARKER = /^\[([ xX])\](?:\s|$)/

// A markdown-it plugin. Finds list items whose first paragraph starts with
// [ ] or [x], removes the marker from the text and adds a task_checkbox
// token in its place. The token's meta holds whether it is checked and the
// source line of its list item, which toggleTaskLine edits. As HTML, the
// checkbox is disabled; markdown.js renders clickable ones.
export function taskLists(md) {
  md.core.ruler.push('task_lists', findTasks)
  md.renderer.rules.task_checkbox = (tokens, idx) =>
    `<input type="checkbox" class="task-list-checkbox"${tokens[idx].meta.checked ? ' checked' : ''} disabled>`
}

function findTasks(state) {
  const tokens = state.tokens
  for (let i = 2; i < tokens.length; i++) {
    const inline = tokens[i]
    if (inline.type !== 'inline' || tokens[i - 1].type !== 'paragraph_open') continue
    const item = tokens[i - 2]
    if (item.type !== 'list_item_open') continue
    const first = inline.children[0]
    const match = first?.type === 'text' && first.content.match(TASK_MARKER)
    if (!match) continue

    first.content = first.content.slice(match[0].length)
    const checkbox = new state.Token('task_checkbox', 'input', 0)
    checkbox.meta = { checked: match[1] !== ' ', line: item.map[0] }
    inline.children.unshift(checkbox)
    item.attrJoin('class', 'task-list-item')
  }
}

// The list marker and task marker at the start of a task's source line,
// after any blockquote markers and indentation.
const TASK_LINE = /^((?:[ \t]*>)*[ \t]*(?:[-+*]|\d{1,9}[.)])[ \t]+)\[[ xX]\]/

// Returns `text` with the task on `line` (0-based) checked or unchecked, or
// null when that line does not start with a task.
export function toggleTaskLine(text, line, checked) {
  const lines = text.split('\n')
  if (!TASK_LINE.test(lines[line] ?? '')) return null
  lines[line] = lines[line].replace(TASK_LINE, `$1[${checked ? 'x' : ' '}]`)
  return lines.join('\n')
}
