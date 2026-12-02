// Repos inside the project's org show just their name; others show owner/name.
export function repoLabel(repo, org) {
  const [owner, name] = repo.split('/')
  return owner === org ? name : repo
}

// A project's repos as links, main repo first.
export function repoLinks({ org = null, repo = null, repos = [] }) {
  return [
    ...(repo ? [{ repo, label: repoLabel(repo, org), main: true }] : []),
    ...repos.map((r) => ({ repo: r, label: repoLabel(r, org), main: false }))
  ]
}

// The project a repo belongs to: one that lists the repo, or else the one
// whose org owns it. Null when no project matches.
export function projectForRepo(projects, repo) {
  const listed = projects.find((p) => p.repo === repo || p.repos.includes(repo))
  if (listed) return listed.slug
  const owner = repo.split('/')[0]
  return projects.find((p) => p.org === owner)?.slug ?? null
}
