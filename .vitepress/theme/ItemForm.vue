<script setup>
import { computed } from 'vue'
import { data } from './content.data.js'
import { STATUSES, STATUS_LABELS, TYPES } from './constants.js'
import { repoFromLinks } from './itemFile.js'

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

// Picking a project or pasting a PR or issue URL fills in the repo, which
// can then be changed by hand. These run on input only, so loading an
// existing item into the form keeps its saved repo.
function onProjectChange() {
  props.form.repo = project.value?.repo ?? ''
}

function onLinkInput() {
  const repo = repoFromLinks(props.form.pr.trim(), props.form.issue.trim())
  if (repo) props.form.repo = repo
}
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
        <span>Status</span>
        <select v-model="form.status">
          <option v-for="s in STATUSES" :key="s" :value="s">{{ STATUS_LABELS[s] }}</option>
        </select>
      </label>
    </div>

    <label>
      <span>Issue</span>
      <input v-model="form.issue" type="url" placeholder="https://" @input="onLinkInput" />
    </label>

    <label>
      <span>PR</span>
      <input v-model="form.pr" type="url" placeholder="https://" @input="onLinkInput" />
    </label>

    <label>
      <span>Repo</span>
      <select v-model="form.repo">
        <option value="">None</option>
        <option v-for="r in repoOptions" :key="r" :value="r">{{ r }}</option>
      </select>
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
