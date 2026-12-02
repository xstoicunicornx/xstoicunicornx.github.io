import fs from 'node:fs'
import path from 'node:path'
import { load as loadYaml } from 'js-yaml'
import { splitFrontmatter } from './frontmatter.js'
import { parseItemFile } from './itemFile.js'
import { validateItem } from './validate.js'

// Loads projects and items at build time and fails the build on invalid data.
export default {
  watch: [
    '../../data/order.json',
    '../../data/projects/*.json',
    '../../projects/*.md',
    '../../items/*.md',
    '../../items/archive/*.md'
  ],
  load(files) {
    const orderFile = files.find((file) => path.basename(file) === 'order.json')
    const projectFiles = files.filter((file) => file !== orderFile && file.endsWith('.json'))
    const pageFiles = files.filter((file) => /(?:^|\/)projects\/[^/]+\.md$/.test(file))
    const itemFiles = files.filter((file) => /(?:^|\/)items\/(?:archive\/)?[^/]+\.md$/.test(file))

    const projects = loadProjects(orderFile, projectFiles, pageFiles)
    const slugs = projects.map((project) => project.slug)
    const items = itemFiles.map((file) => loadItem(file, slugs))

    const seen = new Map()
    for (const item of items) {
      if (seen.has(item.id)) {
        throw new Error(`Item id ${item.id} is used by both ${seen.get(item.id)} and ${item.file}`)
      }
      seen.set(item.id, item.file)
    }

    const nextId = Math.max(0, ...items.map((item) => item.id)) + 1
    return { projects, items, nextId }
  }
}

// Projects appear in the order listed in data/order.json.
// Any project missing from that list goes at the end. Each project also gets
// the org and repos from its projects/<slug>.md page, which the build checks
// separately (see validateProjectPage).
function loadProjects(orderFile, projectFiles, pageFiles) {
  const order = JSON.parse(fs.readFileSync(orderFile, 'utf-8'))
  const rank = (slug) => {
    const i = order.indexOf(slug)
    return i === -1 ? order.length : i
  }

  return projectFiles
    .map((file) => {
      const slug = path.basename(file, '.json')
      const project = JSON.parse(fs.readFileSync(file, 'utf-8'))
      const page = pageFiles.find((f) => path.basename(f, '.md') === slug)
      const fm = page ? loadYaml(splitFrontmatter(fs.readFileSync(page, 'utf-8')).yaml ?? '') ?? {} : {}
      return { slug, ...project, org: fm.org ?? null, repo: fm.repo ?? null, repos: fm.repos ?? [] }
    })
    .sort((a, b) => rank(a.slug) - rank(b.slug))
}

function loadItem(file, slugs) {
  const match = file.match(/(?:^|\/)items\/(?:(archive)\/)?([^/]+)\.md$/)
  const name = match[1] ? `items/archive/${match[2]}.md` : `items/${match[2]}.md`
  const fail = (message) => {
    throw new Error(`${name}: ${message}`)
  }

  if (!/^[1-9]\d*$/.test(match[2])) fail('filename must be a number, like 12.md')

  let fields
  try {
    fields = parseItemFile(fs.readFileSync(file, 'utf-8')).fields
  } catch (err) {
    fail(err.message)
  }

  const item = {
    id: Number(match[2]),
    file: name,
    url: match[1] ? `/items/archive/${match[2]}` : `/items/${match[2]}`,
    archived: Boolean(match[1]),
    ...fields
  }

  const errors = validateItem(item, slugs)
  if (errors.length) fail(errors.join('; '))

  return item
}
