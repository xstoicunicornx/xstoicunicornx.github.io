<script setup>
import { computed } from 'vue'
import { useRouter, withBase } from 'vitepress'
import { canGoBack } from './navigation.js'

// The boxed arrow at the left of the page header. `label` names where it
// goes. With `browserBack`, a plain click goes back in browser history
// instead, unless that would leave the site; the link is the fallback.
//
// VitePress handles link clicks on window in the capture phase, before this
// link's own handler, so a browser-back link is marked vp-raw for VitePress
// to skip, and this handler does the in-site navigation itself.
const props = defineProps({
  href: { type: String, required: true },
  label: { type: String, required: true },
  browserBack: { type: Boolean, default: false }
})

const router = useRouter()

// Where a history back goes is not known, so it is just "Back".
const name = computed(() => (props.browserBack ? 'Back' : `Back to ${props.label}`))

function onClick(event) {
  if (!props.browserBack || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return
  event.preventDefault()
  if (canGoBack()) history.back()
  else router.go(withBase(props.href))
}
</script>

<template>
  <a class="back-link" :class="{ 'vp-raw': browserBack }" :href="withBase(href)" :aria-label="name" :title="name" @click="onClick">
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
