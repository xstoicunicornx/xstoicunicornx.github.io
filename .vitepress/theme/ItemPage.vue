<script setup>
import { openEdit } from './dialogs.js'
import ItemFields from './ItemFields.vue'

defineProps({ item: { type: Object, required: true } })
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
      <Content />
    </div>
  </article>
</template>
