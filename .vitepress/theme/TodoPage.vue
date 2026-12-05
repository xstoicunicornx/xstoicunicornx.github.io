<script setup>
import { data } from './todo.data.js'
import { todo } from './live.js'
import { openTodo } from './dialogs.js'
import LiveMarkdown from './LiveMarkdown.vue'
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

    <p v-if="!todo" class="empty">Nothing to do.</p>
    <!-- The built page renders the list as of the last deploy; a newer one
         from GitHub is rendered in the browser. -->
    <div v-else class="prose">
      <Content v-if="todo === data.body" />
      <LiveMarkdown v-else :source="todo" />
    </div>
  </section>
</template>
