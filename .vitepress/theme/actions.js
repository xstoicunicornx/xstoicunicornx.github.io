import { NEXT_STATUS, STATUS_LABELS } from './constants.js'
import { getFile, moveFile, updateFile, GitHubError } from './github.js'
import { parseItemFile, renderItemFile, today, withStatus } from './itemFile.js'

// Label for the advance button, or null when there is nothing to advance to.
export function advanceLabel(item) {
  if (item.archived) return null
  if (NEXT_STATUS[item.status]) return STATUS_LABELS[NEXT_STATUS[item.status]]
  return 'Archive'
}

// Each action commits to GitHub and returns { text, commitUrl, files },
// where files maps each committed path to its new text, or null if
// deleted, for the caller to show right away (see applyCommit in live.js).

// Reads the item from GitHub and stops if it no longer matches what the page shows.
async function readCurrent(gh, item) {
  const file = await getFile(gh.token, gh.repo, gh.branch, item.file)
  if (!file) {
    throw new GitHubError(`${item.file} is no longer on GitHub. Reload to see the latest.`)
  }
  const parsed = parseItemFile(file.text)
  if (parsed.fields.status !== item.status) {
    throw new GitHubError(
      `Item ${item.id} is ${parsed.fields.status} on GitHub but ${item.status} here. Reload to see the latest.`
    )
  }
  return { ...file, ...parsed }
}

async function writeStatus(gh, item, current, status) {
  const fields = withStatus(current.fields, status, today())
  const text = renderItemFile(fields, current.description)
  const result = await updateFile(
    gh.token, gh.repo, gh.branch, item.file, text, current.sha,
    `Move item ${item.id} to ${status}: ${fields.title}`
  )
  return { ...result, text: `Moved item ${item.id} to ${status}.`, files: { [item.file]: text } }
}

// Moves the item straight to any status, skipping the ones in between.
export async function setItemStatus(gh, item, status) {
  return writeStatus(gh, item, await readCurrent(gh, item), status)
}

export async function advanceItem(gh, item) {
  const current = await readCurrent(gh, item)
  const next = NEXT_STATUS[item.status]
  if (next) return writeStatus(gh, item, current, next)

  const to = `items/archive/${item.id}.md`
  const result = await moveFile(
    gh.token, gh.repo, gh.branch, item.file, to, current.text,
    `Archive item ${item.id}: ${current.fields.title}`
  )
  return {
    ...result,
    text: `Archived item ${item.id}.`,
    files: { [item.file]: null, [to]: current.text }
  }
}
