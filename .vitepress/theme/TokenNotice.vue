<script setup>
import { openToken } from './dialogs.js'

defineProps({
  action: { type: String, required: true },
  subject: { type: String, default: 'items' }
})
</script>

<template>
  <p class="notice">
    No GitHub token is set, so {{ subject }} can't be {{ action }} yet.
    <button type="button" class="link-button" @click="openToken">Set a token</button>
  </p>
</template>
