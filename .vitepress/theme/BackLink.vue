<script setup>
import { withBase } from 'vitepress'

// The boxed arrow at the left of the page header. `label` names where it goes.
defineProps({
  href: { type: String, required: true },
  label: { type: String, required: true }
})
</script>

<template>
  <a class="back-link" :href="withBase(href)" :aria-label="`Back to ${label}`" :title="`Back to ${label}`">
    <svg viewBox="0 0 16 16" width="18" height="18" aria-hidden="true">
      <path
        d="M10 3L5 8l5 5"
        fill="none"
        stroke="currentColor"
        stroke-width="1.6"
        stroke-linecap="round"
        stroke-linejoin="round"
      />
    </svg>
  </a>
</template>
