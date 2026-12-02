<script setup>
import { ref } from 'vue'
import { useData, useRouter, withBase } from 'vitepress'
import { data } from './content.data.js'
import { relevantDate, sortItems } from './items.js'
import { STATUSES, STATUS_LABELS } from './constants.js'
import { advanceItem, advanceLabel, setItemStatus } from './actions.js'
import { repoLabel } from './repos.js'
import { GitHubError, token } from './github.js'
import { openEdit, openToken } from './dialogs.js'
import { recordChange } from './localChanges.js'
import { showToast } from './toast.js'
import ItemFields from './ItemFields.vue'

const props = defineProps({
  items: { type: Array, required: true },
  showProject: { type: Boolean, default: false }
})

const { site } = useData()
const router = useRouter()
const projects = Object.fromEntries(data.projects.map((p) => [p.slug, p]))
const busy = ref(new Set())

// Clicking anywhere on a row opens the item page, except on its own links,
// buttons and status menu. The title link covers keyboard and middle-click.
function openItem(item, event) {
  if (event.target.closest('a, button, select')) return
  router.go(withBase(item.url))
}

// The status menu resets to its blank placeholder after each pick.
function pickStatus(item, event) {
  const status = event.target.value
  event.target.value = ''
  if (status) run(item, (gh, current) => setItemStatus(gh, current, status))
}

async function run(item, action) {
  if (!token.value) {
    showToast('No GitHub token is set.', { error: true, link: { action: openToken, text: 'Set a token' } })
    return
  }
  busy.value = new Set(busy.value).add(item.id)
  try {
    const { text, commitUrl, item: changed } = await action({ token: token.value, ...site.value.themeConfig }, item)
    recordChange(changed)
    showToast(text, commitUrl ? { link: { href: commitUrl, text: 'View commit' } } : {})
  } catch (err) {
    showToast(err instanceof GitHubError ? err.message : `Request failed: ${err.message}`, { error: true })
  } finally {
    const next = new Set(busy.value)
    next.delete(item.id)
    busy.value = next
  }
}
</script>

<template>
  <ul class="item-list">
    <li
      v-for="item in sortItems(props.items)"
      :key="item.id"
      class="item-row"
      :class="{ 'item-busy': busy.has(item.id) }"
      @click="openItem(item, $event)"
    >
      <div class="item-head">
        <a class="item-title" :href="withBase(item.url)">{{ item.title }}</a>
        <span class="item-meta">
          <span v-if="showProject">{{ projects[item.project]?.name }}</span>
          <span v-if="item.repo">{{ repoLabel(item.repo, projects[item.project]?.org) }}</span>
          <span>{{ item.type }}</span>
          <span>{{ relevantDate(item) }}</span>
        </span>

        <div class="item-actions">
          <button
            type="button"
            class="icon-button"
            title="Edit"
            aria-label="Edit"
            :disabled="busy.has(item.id)"
            @click="openEdit(item)"
          >
            <svg viewBox="0 0 16 16" width="15" height="15" aria-hidden="true">
              <path
                d="M11.5 1.5l3 3L5 14H2v-3z"
                fill="none"
                stroke="currentColor"
                stroke-width="1.4"
                stroke-linejoin="round"
              />
            </svg>
          </button>

          <div v-if="advanceLabel(item)" class="split-button">
            <button
              type="button"
              class="action-button"
              :disabled="busy.has(item.id)"
              @click="run(item, advanceItem)"
            >
              {{ advanceLabel(item) }}
            </button>
            <span class="status-menu">
              <select
                class="action-button"
                title="Move to status"
                aria-label="Move to status"
                :disabled="busy.has(item.id)"
                @change="pickStatus(item, $event)"
              >
                <option value="" selected disabled hidden></option>
                <option v-for="s in STATUSES.filter((s) => s !== item.status)" :key="s" :value="s">
                  {{ STATUS_LABELS[s] }}
                </option>
              </select>
              <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true">
                <path
                  d="M4 6l4 4 4-4"
                  fill="none"
                  stroke="currentColor"
                  stroke-width="1.6"
                  stroke-linecap="round"
                  stroke-linejoin="round"
                />
              </svg>
            </span>
          </div>
        </div>
      </div>

      <ItemFields class="item-details" :item="item" brief />
    </li>
  </ul>
</template>
