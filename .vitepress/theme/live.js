import { computed, ref, watch } from 'vue'
import { data } from './content.data.js'
import { data as todoData } from './todo.data.js'
import { getContentFiles, token } from './github.js'
import { itemsFromFiles } from './itemFile.js'
import { TODO_FILE, todoBody } from './todoFile.js'

// With a token set, the pages show items and the todo list as they are on
// GitHub, read when the page loads and again whenever the tab comes back
// into view. Commits from this page apply right away. Without a token, the
// pages show the data from the last deploy, which data-only commits do not
// trigger (see .github/workflows/deploy.yml).
//
// Nothing is read until the page is mounted, so the first client render
// matches the server-rendered HTML.

const files = ref(null) // { [path]: text } as on GitHub, or null until read
const loadError = ref(null)
export const liveStatus = ref('off') // 'off', 'loading', 'ready' or 'failed'

let source = null // { repo, branch } of the site's own repo
let generation = 0 // bumped by each read and commit; older reads are dropped

// Starts reading from GitHub. Called once, when the layout mounts.
export function startLive(themeConfig) {
  if (source) return
  source = { repo: themeConfig.repo, branch: themeConfig.branch }
  watch(token, refresh, { immediate: true })
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') refresh()
  })
}

export async function refresh() {
  const gen = ++generation
  if (!token.value) {
    files.value = null
    loadError.value = null
    liveStatus.value = 'off'
    return
  }
  if (!files.value) liveStatus.value = 'loading'
  try {
    const read = await getContentFiles(token.value, source.repo, source.branch)
    if (gen !== generation) return
    files.value = read
    loadError.value = null
    liveStatus.value = 'ready'
  } catch (err) {
    if (gen !== generation) return
    loadError.value = err.message
    liveStatus.value = files.value ? 'ready' : 'failed'
  }
}

// Shows a commit made from this page without waiting for a new read.
// `changes` maps each committed path to its new text, or null if deleted.
// A read already under way may predate the commit, so it is dropped.
export function applyCommit(changes) {
  generation++
  if (!files.value) {
    refresh()
    return
  }
  const next = { ...files.value }
  for (const [path, text] of Object.entries(changes)) {
    if (text === null) delete next[path]
    else next[path] = text
  }
  files.value = next
}

const slugs = data.projects.map((project) => project.slug)

const parsed = computed(() => {
  if (!files.value) return null
  const itemFiles = Object.entries(files.value)
    .filter(([path]) => path.startsWith('items/'))
    .map(([path, text]) => ({ path, text }))
  return itemsFromFiles(itemFiles, slugs)
})

export const items = computed(() => parsed.value?.items ?? data.items)

export const todo = computed(() =>
  files.value ? todoBody(files.value[TODO_FILE] ?? '') : todoData.body
)

// Problems to show at the top of the page: a failed read, and item files
// on GitHub that are invalid and so left out.
export const liveProblems = computed(() => [
  ...(loadError.value ? [`Could not read the latest data from GitHub: ${loadError.value}`] : []),
  ...(parsed.value?.errors ?? [])
])
