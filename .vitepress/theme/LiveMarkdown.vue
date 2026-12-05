<script setup>
import { ref, watchEffect } from 'vue'

// Markdown read from GitHub, rendered in the browser. The renderer loads
// on first use, so pages that only show built content do not download it.
const props = defineProps({ source: { type: String, required: true } })

const html = ref('')

watchEffect(async () => {
  const source = props.source
  const { renderMarkdown } = await import('./markdown.js')
  if (props.source === source) html.value = renderMarkdown(source)
})
</script>

<template>
  <div v-html="html"></div>
</template>
