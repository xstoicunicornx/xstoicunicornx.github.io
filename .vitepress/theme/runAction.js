import { GitHubError, token } from './github.js'
import { openToken } from './dialogs.js'
import { applyCommit } from './live.js'
import { showToast } from './toast.js'

// Runs an action from actions.js on `item` with the saved token, shows its
// commit on the page and reports the result in a toast.
export async function runAction(themeConfig, item, action) {
  if (!token.value) {
    showToast('No GitHub token is set.', { error: true, link: { action: openToken, text: 'Set a token' } })
    return
  }
  try {
    const { text, commitUrl, files } = await action({ token: token.value, ...themeConfig }, item)
    applyCommit(files)
    showToast(text, commitUrl ? { link: { href: commitUrl, text: 'View commit' } } : {})
  } catch (err) {
    showToast(err instanceof GitHubError ? err.message : `Request failed: ${err.message}`, { error: true })
  }
}
