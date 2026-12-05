<script setup>
import { openEdit } from './dialogs.js'
import ItemFields from './ItemFields.vue'
import LiveMarkdown from './LiveMarkdown.vue'

// `builtDescription` is the description this page was built with, or null
// when the item has no built page (it is newer than the last deploy). The
// built page renders it; a newer one from GitHub is rendered in the browser.
defineProps({
  item: { type: Object, required: true },
  builtDescription: { type: String, default: null }
})
</script>

<template>
  <article class="item-page">
    <div class="page-head">
      <h1 class="page-title">{{ item.title }}</h1>
      <div class="page-actions">
        <button type="button" class="action-button" @click="openEdit(item)">Edit</button>
      </div>
    </div>
    <ItemFields :item="item" />
    <div class="prose">
      <Content v-if="item.description === builtDescription" />
      <LiveMarkdown v-else :source="item.description" />
    </div>
  </article>
</template>
