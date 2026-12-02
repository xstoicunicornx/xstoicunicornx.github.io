import { computed, onMounted, ref } from 'vue'
import { data } from './todo.data.js'

// A todo list saved from this browser shows right away, as plain text, until
// the site rebuilds. Like item changes (see localChanges.js), it is dropped
// once the built list matches it, or after 30 minutes.

const KEY = 'todo-change'
const MAX_AGE = 30 * 60 * 1000

const saved = ref(null) // { body, savedAt }
let loaded = false

function load() {
  if (loaded) return
  loaded = true
  try {
    saved.value = JSON.parse(localStorage.getItem(KEY) ?? 'null')
  } catch {
    saved.value = null
  }
  if (saved.value && (Date.now() - saved.value.savedAt > MAX_AGE || saved.value.body === data.body)) {
    saved.value = null
    try {
      localStorage.removeItem(KEY)
    } catch {}
  }
}

export function recordTodo(body) {
  saved.value = { body, savedAt: Date.now() }
  try {
    localStorage.setItem(KEY, JSON.stringify(saved.value))
  } catch {}
}

// The body saved from this browser that the build does not have yet, or
// null. Applies only after mount, so the first client render matches the
// server-rendered HTML.
export function useSavedTodo() {
  const mounted = ref(false)
  onMounted(() => {
    load()
    mounted.value = true
  })
  return computed(() => (mounted.value && saved.value ? saved.value.body : null))
}
