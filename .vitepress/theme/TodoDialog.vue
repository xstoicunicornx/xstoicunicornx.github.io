<script setup>
import { ref, watch } from 'vue'
import { useData } from 'vitepress'
import { GitHubError, getFile, token, updateFile } from './github.js'
import { TODO_FILE, todoBody, withTodoBody } from './todoFile.js'
import { recordTodo } from './todo.js'
import { todoOpen } from './dialogs.js'
import { showToast } from './toast.js'
import BaseDialog from './BaseDialog.vue'
import TokenNotice from './TokenNotice.vue'

// Edits the todo list as Markdown and commits todo.md.

const { site } = useData()

const text = ref('')
const file = ref(null) // { text, sha } as read from GitHub
const loading = ref(false)
const saving = ref(false)
const error = ref(null)

// Edit the version on GitHub, not the built one, which may be out of date.
// Also reruns when a token is set from inside this dialog.
watch([todoOpen, token], async ([open], [wasOpen]) => {
  if (open && !wasOpen) {
    file.value = null
    error.value = null
  }
  if (!open || !token.value || file.value || loading.value) return
  loading.value = true
  try {
    const { repo, branch } = site.value.themeConfig
    const read = await getFile(token.value, repo, branch, TODO_FILE)
    if (!read) throw new GitHubError(`${TODO_FILE} is not on GitHub.`)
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
    const { repo, branch } = site.value.themeConfig
    const { commitUrl } = await updateFile(
      token.value, repo, branch, TODO_FILE,
      withTodoBody(file.value.text, text.value), file.value.sha,
      'Edit todo list'
    )
    recordTodo(text.value.trim())
    showToast('Saved the todo list.', commitUrl ? { link: { href: commitUrl, text: 'View commit' } } : {})
    todoOpen.value = false
  } catch (err) {
    error.value = err instanceof GitHubError ? err.message : `Request failed: ${err.message}`
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <BaseDialog :open="todoOpen" title="Edit todo list" @close="todoOpen = false">
    <TokenNotice v-if="!token" subject="the todo list" action="edited" />
    <p v-else-if="loading" class="empty">Loading from GitHub…</p>

    <p v-if="error" class="form-errors">{{ error }}</p>

    <form v-if="file" class="item-form" @submit.prevent="save">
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
