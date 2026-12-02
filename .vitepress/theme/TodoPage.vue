<script setup>
import { data } from './todo.data.js'
import { useSavedTodo } from './todo.js'
import { openTodo } from './dialogs.js'

const saved = useSavedTodo()
</script>

<template>
  <section class="todo-page">
    <div class="page-head">
      <h1 class="page-title">Todo</h1>
      <div class="page-actions">
        <button type="button" class="action-button" @click="openTodo('add')">Add</button>
        <button type="button" class="action-button" @click="openTodo('edit')">Edit</button>
      </div>
    </div>

    <template v-if="saved !== null">
      <p class="empty">Your saved list, shown as plain text until the site rebuilds.</p>
      <p v-if="!saved" class="empty">Nothing to do.</p>
      <pre v-else class="todo-text">{{ saved }}</pre>
    </template>
    <p v-else-if="!data.body" class="empty">Nothing to do.</p>
    <div v-else class="prose">
      <Content />
    </div>
  </section>
</template>
