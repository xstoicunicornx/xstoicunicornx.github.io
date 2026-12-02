import { ref } from 'vue'

// The item pop-up: null, { mode: 'new', project }, or { mode: 'edit', item }.
export const itemDialog = ref(null)
export const tokenOpen = ref(false)
// The todo pop-up: null, 'edit' for the whole list, or 'add' for one bullet.
export const todoDialog = ref(null)

export function openNew(project = '') {
  itemDialog.value = { mode: 'new', project }
}

export function openEdit(item) {
  itemDialog.value = { mode: 'edit', item }
}

export function openToken() {
  tokenOpen.value = true
}

export function openTodo(mode = 'edit') {
  todoDialog.value = mode
}
