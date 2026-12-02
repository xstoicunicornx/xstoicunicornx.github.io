import { splitFrontmatter } from './frontmatter.js'

// The todo list is the Markdown body of todo.md, edited as a whole.

export const TODO_FILE = 'todo.md'

// Restores the page layout if the frontmatter was lost in a hand edit.
const DEFAULT_HEAD = '---\nlayout: todo\ntitle: Todo\n---\n'

export function todoBody(text) {
  return splitFrontmatter(text).body.trim()
}

// Replaces the body of the file, keeping its frontmatter.
export function withTodoBody(text, body) {
  const head = splitFrontmatter(text).head ?? DEFAULT_HEAD
  const trimmed = body.trim()
  return head + (trimmed ? `\n${trimmed}\n` : '')
}
