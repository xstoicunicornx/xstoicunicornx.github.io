import fs from 'node:fs'
import path from 'node:path'
import { load as loadYaml } from 'js-yaml'
import { splitFrontmatter } from './frontmatter.js'
import { itemsFromFiles } from './itemFile.js'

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
    const { items, errors } = itemsFromFiles(
      itemFiles.map((file) => ({ path: itemPath(file), text: fs.readFileSync(file, 'utf-8') })),
      projects.map((project) => project.slug)
    )
    if (errors.length) throw new Error(errors.join('\n'))
    return { projects, items }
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

// The path from the site root, like items/3.md or items/archive/3.md.
function itemPath(file) {
  const match = file.match(/(?:^|\/)(items\/(?:archive\/)?[^/]+\.md)$/)
  return match[1]
}
