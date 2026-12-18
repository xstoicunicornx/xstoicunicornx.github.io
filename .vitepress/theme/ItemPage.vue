<script setup>
import { ref } from 'vue'
import { useData } from 'vitepress'
import { openEdit } from './dialogs.js'
import { setTaskChecked } from './actions.js'
import { runAction } from './runAction.js'
import ItemFields from './ItemFields.vue'
import MarkdownView from './MarkdownView.vue'

// `builtDescription` is the description this page was built with, or null
// when the item has no built page (it is newer than the last deploy). The
// built page shows until the description renders in the browser.
const props = defineProps({
  item: { type: Object, required: true },
  builtDescription: { type: String, default: null }
})

const { site } = useData()
const saving = ref(false)

// Clicking a task's checkbox commits the change; it shows once committed.
async function toggleTask(line, checked) {
  saving.value = true
  try {
    await runAction(site.value.themeConfig, props.item, (gh, item) => setTaskChecked(gh, item, line, checked))
  } finally {
    saving.value = false
  }
}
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
      <MarkdownView :source="item.description" :on-toggle="toggleTask" :disabled="saving">
        <Content v-if="item.description === builtDescription" />
      </MarkdownView>
    </div>
  </article>
</template>
