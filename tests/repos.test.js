import { test } from 'node:test'
import assert from 'node:assert/strict'
import { projectForRepo, repoLabel, repoLinks } from '../.vitepress/theme/repos.js'

test('repo labels drop the project org', () => {
  assert.equal(repoLabel('payjoin/rust-payjoin', 'payjoin'), 'rust-payjoin')
  assert.equal(repoLabel('other/x', 'payjoin'), 'other/x')
  assert.equal(repoLabel('romanz/electrs', null), 'romanz/electrs')
})

test('repo links put the main repo first', () => {
  assert.deepEqual(repoLinks({ org: 'p', repo: 'p/main', repos: ['p/a', 'q/b'] }), [
    { repo: 'p/main', label: 'main', main: true },
    { repo: 'p/a', label: 'a', main: false },
    { repo: 'q/b', label: 'q/b', main: false }
  ])
  assert.deepEqual(repoLinks({ org: 'p', repos: ['p/a'] }), [{ repo: 'p/a', label: 'a', main: false }])
  assert.deepEqual(repoLinks({ repo: 'r/e' }), [{ repo: 'r/e', label: 'r/e', main: true }])
})

test('projectForRepo prefers a project listing the repo over an org match', () => {
  const projects = [
    { slug: 'payjoin', org: 'payjoin', repo: 'payjoin/rust-payjoin', repos: [] },
    { slug: 'electrs', org: null, repo: 'romanz/electrs', repos: [] },
    { slug: 'mine', org: 'me', repo: null, repos: ['payjoin/fork'] }
  ]
  assert.equal(projectForRepo(projects, 'payjoin/rust-payjoin'), 'payjoin')
  assert.equal(projectForRepo(projects, 'payjoin/other'), 'payjoin')
  assert.equal(projectForRepo(projects, 'payjoin/fork'), 'mine')
  assert.equal(projectForRepo(projects, 'romanz/electrs'), 'electrs')
  assert.equal(projectForRepo(projects, 'me/anything'), 'mine')
  assert.equal(projectForRepo(projects, 'romanz/other'), null)
})
