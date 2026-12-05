import MarkdownIt from 'markdown-it'

// Renders Markdown read from GitHub that is newer than the build. Raw HTML
// is shown as text rather than run, since the page holds the GitHub token.
// Like VitePress, external links open in a new tab.
const md = new MarkdownIt({ html: false, linkify: true })

const renderLink = md.renderer.rules.link_open ?? ((tokens, idx, opts, env, self) => self.renderToken(tokens, idx, opts))
md.renderer.rules.link_open = (tokens, idx, opts, env, self) => {
  if (/^https?:\/\//.test(tokens[idx].attrGet('href') ?? '')) {
    tokens[idx].attrSet('target', '_blank')
    tokens[idx].attrSet('rel', 'noreferrer')
  }
  return renderLink(tokens, idx, opts, env, self)
}

export function renderMarkdown(text) {
  return md.render(text)
}
