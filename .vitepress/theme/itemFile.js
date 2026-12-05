import { load } from 'js-yaml'
import { STATUS_DATE_FIELDS } from './constants.js'
import { splitFrontmatter } from './frontmatter.js'
import { validateItem } from './validate.js'

// Item files are Markdown with YAML frontmatter. The build and the
// browser both read and write them through these functions.

// Returns { fields, description }. Throws on malformed frontmatter or dates.
export function parseItemFile(text) {
  const { yaml, body } = splitFrontmatter(text)
  if (yaml === null) throw new Error('missing frontmatter')
  const fm = load(yaml) ?? {}
  const fields = {
    title: fm.title,
    project: fm.project,
    type: fm.type,
    status: fm.status,
    links: fm.links ?? [],
    issue: fm.issue ?? null,
    pr: fm.pr ?? null,
    // Files written by hand may not have a repo line, so derive it. An empty
    // line means no repo was chosen and stays empty.
    repo: 'repo' in fm ? fm.repo : repoFromLinks(fm.pr ?? null, fm.issue ?? null),
    created: toDate(fm.created, 'created'),
    activated: toDate(fm.activated, 'activated'),
    completed: toDate(fm.completed, 'completed'),
    cancelled: toDate(fm.cancelled, 'cancelled')
  }
  return { fields, description: body.trim() }
}

// Turns item files into items. `files` is a list of { path, text } with
// paths like items/3.md or items/archive/3.md. The build fails on any
// error; the browser leaves out the bad files and lists the errors.
export function itemsFromFiles(files, projectSlugs) {
  const items = []
  const errors = []
  const seen = new Map()
  for (const { path, text } of files) {
    let item
    try {
      item = itemFromFile(path, text, projectSlugs)
    } catch (err) {
      errors.push(`${path}: ${err.message}`)
      continue
    }
    if (seen.has(item.id)) {
      errors.push(`Item id ${item.id} is used by both ${seen.get(item.id)} and ${path}`)
      continue
    }
    seen.set(item.id, path)
    items.push(item)
  }
  return { items, errors }
}

function itemFromFile(path, text, projectSlugs) {
  const match = path.match(/^items\/(?:(archive)\/)?([^/]+)\.md$/)
  if (!match) throw new Error('not an item file')
  if (!/^[1-9]\d*$/.test(match[2])) throw new Error('filename must be a number, like 12.md')

  const { fields, description } = parseItemFile(text)
  const item = {
    id: Number(match[2]),
    file: path,
    url: match[1] ? `/items/archive/${match[2]}` : `/items/${match[2]}`,
    archived: Boolean(match[1]),
    ...fields,
    description
  }

  const errors = validateItem(item, projectSlugs)
  if (errors.length) throw new Error(errors.join('; '))
  return item
}

function toDate(value, field) {
  if (value === undefined || value === null) return null
  if (value instanceof Date) return value.toISOString().slice(0, 10)
  if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value)) return value
  throw new Error(`${field} must be a date like 2026-11-06`)
}

// JSON strings and arrays are valid YAML, so JSON.stringify quotes values safely.
export function renderItemFile(fields, description) {
  const value = (v) => (v === null ? '' : JSON.stringify(v))
  const date = (v) => v ?? ''
  const lines = [
    '---',
    `title: ${value(fields.title)}`,
    `project: ${fields.project}`,
    `type: ${fields.type}`,
    `status: ${fields.status}`,
    `links: ${value(fields.links)}`,
    `issue: ${value(fields.issue)}`,
    `pr: ${value(fields.pr)}`,
    `repo: ${value(fields.repo)}`,
    `created: ${date(fields.created)}`,
    `activated: ${date(fields.activated)}`,
    `completed: ${date(fields.completed)}`,
    `cancelled: ${date(fields.cancelled)}`,
    '---',
    ''
  ]
  const body = description.trim()
  return lines.join('\n').replace(/ +$/gm, '') + (body ? `\n${body}\n` : '')
}

// "owner/name" from a GitHub issue or PR URL, or null for any other URL.
export function repoFromUrl(url) {
  const match = url?.match(/^https?:\/\/github\.com\/([^/\s]+)\/([^/\s]+)\/(?:pull|issues)\/\d+/)
  return match ? `${match[1]}/${match[2]}` : null
}

// The PR link takes precedence over the issue link.
export function repoFromLinks(pr, issue) {
  return repoFromUrl(pr) ?? repoFromUrl(issue)
}

// Returns a copy with the new status, filling in that status's date if unset.
export function withStatus(fields, status, date) {
  const next = { ...fields, status }
  const dateField = STATUS_DATE_FIELDS[status]
  if (dateField && !next[dateField]) next[dateField] = date
  return next
}

export function today() {
  const d = new Date()
  const pad = (n) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`
}

// Form state uses strings for every input; links are one per line.
export function fieldsToForm(fields, description) {
  return {
    title: fields.title ?? '',
    project: fields.project,
    type: fields.type,
    status: fields.status,
    issue: fields.issue ?? '',
    pr: fields.pr ?? '',
    repo: fields.repo ?? '',
    links: fields.links.join('\n'),
    description
  }
}

// Applies form input on top of `base`. Changing the status fills in the
// date for the new status if it is not already set.
export function formToFields(form, base, date) {
  const optional = (v) => v.trim() || null
  const fields = {
    ...base,
    title: form.title.trim(),
    project: form.project,
    type: form.type,
    links: form.links.split('\n').map((l) => l.trim()).filter(Boolean),
    issue: optional(form.issue),
    pr: optional(form.pr),
    repo: optional(form.repo)
  }
  return form.status === base.status ? fields : withStatus(fields, form.status, date)
}
