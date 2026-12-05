<script setup>
import { computed, onBeforeUnmount } from 'vue'
import { data } from './content.data.js'
import { STATUSES, STATUS_LABELS, TYPES } from './constants.js'
import { repoFromLinks } from './itemFile.js'
import { token } from './github.js'
import { loadRef, parseRef } from './githubRefs.js'
import { projectForRepo } from './repos.js'

// The parent owns `form` (see fieldsToForm) and handles submit.
const props = defineProps({
  form: { type: Object, required: true },
  submitLabel: { type: String, required: true },
  busy: { type: Boolean, default: false }
})
defineEmits(['submit'])

const project = computed(() => data.projects.find((p) => p.slug === props.form.project))

// The project's repos, plus the current repo if it is from elsewhere
// (such as a PR in another org).
const repoOptions = computed(() => {
  const repos = project.value ? [project.value.repo, ...project.value.repos].filter(Boolean) : []
  return props.form.repo && !repos.includes(props.form.repo) ? [props.form.repo, ...repos] : repos
})

// Options show just the repo name, unless two options share a name.
function repoOptionLabel(repo) {
  const name = repo.split('/')[1]
  const shared = repoOptions.value.filter((r) => r.split('/')[1] === name).length > 1
  return shared ? repo : name
}

// Picking a project fills in its main repo. Pasting a PR or issue URL fills
// in the repo, the project that repo belongs to, and the title if it is
// blank. All of these can then be changed by hand. They run on input only,
// so loading an existing item into the form keeps its saved values.
function onProjectChange() {
  props.form.repo = project.value?.repo ?? ''
}

function onLinkInput(field) {
  const repo = repoFromLinks(props.form.pr.trim(), props.form.issue.trim())
  if (repo) {
    const slug = projectForRepo(data.projects, repo)
    if (slug) props.form.project = slug
    props.form.repo = repo
  }
  fillTitle(field)
}

// The title is fetched from GitHub a moment after the link stops changing,
// so typing a URL by hand does not fetch every partial number along the way.
// A title filled in this way counts as blank, so a corrected link replaces it.
let autoTitle = null
let timer

function fillTitle(field) {
  clearTimeout(timer)
  const url = props.form[field].trim()
  const ref = parseRef(url)
  if (!ref) return
  timer = setTimeout(async () => {
    const info = await loadRef(token.value, ref)
    const title = props.form.title.trim()
    if (!info || props.form[field].trim() !== url) return
    if (title && title !== autoTitle) return
    props.form.title = autoTitle = info.title
  }, 400)
}

onBeforeUnmount(() => clearTimeout(timer))
</script>

<template>
  <form class="item-form" @submit.prevent="$emit('submit')">
    <label>
      <span>Title</span>
      <input v-model="form.title" type="text" required />
    </label>

    <fieldset class="choice">
      <legend>Type</legend>
      <label v-for="t in TYPES" :key="t">
        <input v-model="form.type" type="radio" name="type" :value="t" />
        <span>{{ t }}</span>
      </label>
    </fieldset>

    <div class="form-row">
      <label>
        <span>Project</span>
        <select v-model="form.project" @change="onProjectChange">
          <option v-for="p in data.projects" :key="p.slug" :value="p.slug">{{ p.name }}</option>
        </select>
      </label>
      <label>
        <span>Repo</span>
        <select v-model="form.repo">
          <option value="">None</option>
          <option v-for="r in repoOptions" :key="r" :value="r">{{ repoOptionLabel(r) }}</option>
        </select>
      </label>
      <label>
        <span>Status</span>
        <select v-model="form.status">
          <option v-for="s in STATUSES" :key="s" :value="s">{{ STATUS_LABELS[s] }}</option>
        </select>
      </label>
    </div>

    <label>
      <span>Issue</span>
      <input v-model="form.issue" type="url" placeholder="https://" @input="onLinkInput('issue')" />
    </label>

    <label>
      <span>PR</span>
      <input v-model="form.pr" type="url" placeholder="https://" @input="onLinkInput('pr')" />
    </label>

    <label>
      <span>Links, one per line</span>
      <textarea v-model="form.links" rows="3"></textarea>
    </label>

    <label>
      <span>Description</span>
      <textarea v-model="form.description" rows="6"></textarea>
    </label>

    <button type="submit" class="submit" :disabled="busy">
      {{ busy ? 'Committing…' : submitLabel }}
    </button>
  </form>
</template>
