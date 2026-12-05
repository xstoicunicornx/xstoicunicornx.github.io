<script setup>
import { computed, ref, watch } from 'vue'
import { useData } from 'vitepress'
import { GitHubError, getFile, token, updateFile } from './github.js'
import { TODO_FILE, appendTodoItem, todoBody, withTodoBody } from './todoFile.js'
import { applyCommit } from './live.js'
import { todoDialog } from './dialogs.js'
import { showToast } from './toast.js'
import BaseDialog from './BaseDialog.vue'
import TokenNotice from './TokenNotice.vue'

// Edits the todo list as Markdown, or adds one bullet to its end, and
// commits todo.md.

const { site } = useData()

const text = ref('') // the whole list when editing, the new bullet when adding
const file = ref(null) // { text, sha } as read from GitHub, when editing
const loading = ref(false)
const saving = ref(false)
const error = ref(null)

const adding = computed(() => todoDialog.value === 'add')

function readTodo() {
  const { repo, branch } = site.value.themeConfig
  return getFile(token.value, repo, branch, TODO_FILE).then((read) => {
    if (!read) throw new GitHubError(`${TODO_FILE} is not on GitHub.`)
    return read
  })
}

// Edit the version on GitHub, not the built one, which may be out of date.
// Also reruns when a token is set from inside this dialog.
watch([todoDialog, token], async ([mode], [oldMode]) => {
  if (mode !== oldMode) {
    text.value = ''
    file.value = null
    error.value = null
  }
  if (mode !== 'edit' || !token.value || file.value || loading.value) return
  loading.value = true
  try {
    const read = await readTodo()
    text.value = todoBody(read.text)
    file.value = read
  } catch (err) {
    error.value = err instanceof GitHubError ? err.message : `Could not load the todo list: ${err.message}`
  } finally {
    loading.value = false
  }
})

async function save() {
  error.value = null
  saving.value = true
  try {
    // Adding reads the file at save time, so the bullet goes on the latest list.
    const current = adding.value ? await readTodo() : file.value
    const body = adding.value ? appendTodoItem(todoBody(current.text), text.value) : text.value.trim()
    const { repo, branch } = site.value.themeConfig
    const content = withTodoBody(current.text, body)
    const { commitUrl } = await updateFile(
      token.value, repo, branch, TODO_FILE, content, current.sha,
      adding.value ? `Add to todo list: ${text.value.trim()}` : 'Edit todo list'
    )
    applyCommit({ [TODO_FILE]: content })
    showToast(
      adding.value ? 'Added to the todo list.' : 'Saved the todo list.',
      commitUrl ? { link: { href: commitUrl, text: 'View commit' } } : {}
    )
    todoDialog.value = null
  } catch (err) {
    error.value = err instanceof GitHubError ? err.message : `Request failed: ${err.message}`
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <BaseDialog
    :open="Boolean(todoDialog)"
    :title="adding ? 'Add to todo list' : 'Edit todo list'"
    @close="todoDialog = null"
  >
    <TokenNotice v-if="!token" subject="the todo list" action="edited" />
    <p v-else-if="loading" class="empty">Loading from GitHub…</p>

    <p v-if="error" class="form-errors">{{ error }}</p>

    <form v-if="token && adding" class="item-form" @submit.prevent="save">
      <label>
        <span>New item</span>
        <input v-model="text" type="text" required />
      </label>
      <button type="submit" class="submit" :disabled="saving || !text.trim()">
        {{ saving ? 'Committing…' : 'Add' }}
      </button>
    </form>

    <form v-else-if="file" class="item-form" @submit.prevent="save">
      <label>
        <span>Markdown</span>
        <textarea v-model="text" class="todo-editor" rows="16"></textarea>
      </label>
      <button type="submit" class="submit" :disabled="saving">
        {{ saving ? 'Committing…' : 'Save' }}
      </button>
    </form>
  </BaseDialog>
</template>
