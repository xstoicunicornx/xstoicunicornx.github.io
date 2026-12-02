// Splits Markdown into its frontmatter and body. `head` is the whole
// frontmatter block including the --- lines, and `yaml` is what is inside
// it. Both are null when the text has no frontmatter.
const FRONTMATTER = /^---\r?\n([\s\S]*?)\r?\n---\r?\n?/

export function splitFrontmatter(text) {
  const match = text.match(FRONTMATTER)
  if (!match) return { head: null, yaml: null, body: text }
  return { head: match[0], yaml: match[1], body: text.slice(match[0].length) }
}
