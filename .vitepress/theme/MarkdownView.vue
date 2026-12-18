<script>
import { h, onMounted, shallowRef } from 'vue'
import GitHubRef from './GitHubRef.vue'

// Markdown read from GitHub, rendered in the browser. Bare GitHub issue and
// PR links show like GitHub shows them (see GitHubRef). The renderer loads
// after mount, so until then, and on the server, the default slot shows
// instead: the page as built, when there is one.
//
// `onToggle(line, checked)` makes task checkboxes clickable (see
// renderMarkdown in markdown.js), and `disabled` turns them off again.
export default {
  props: {
    source: { type: String, required: true },
    onToggle: { type: Function, default: null },
    disabled: { type: Boolean, default: false }
  },
  setup(props, { slots }) {
    const renderer = shallowRef(null)
    onMounted(async () => {
      renderer.value = (await import('./markdown.js')).renderMarkdown
    })
    const refLink = (url) => h(GitHubRef, { url })

    return () => {
      if (!renderer.value) return slots.default?.()
      const { source, onToggle, disabled } = props
      return renderer.value(source, { refLink, onToggle, disabled })
    }
  }
}
</script>
