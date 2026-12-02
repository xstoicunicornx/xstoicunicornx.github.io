<script setup>
import { computed } from 'vue'
import { withBase } from 'vitepress'
import { data } from './content.data.js'
import { useItems } from './localChanges.js'
import { repoLinks } from './repos.js'
import { REPO_ICON } from './octicons.js'
import ItemList from './ItemList.vue'

const items = useItems()
const active = computed(() => items.value.filter((item) => !item.archived && item.status === 'active'))
</script>

<template>
  <section class="home">
    <section v-if="active.length" class="item-section">
      <h2 class="section-label">Active</h2>
      <ItemList :items="active" show-project />
    </section>

    <ul class="projects">
      <li v-for="project in data.projects" :key="project.slug" class="project">
        <!-- The name link stretches over the whole card; the repo links sit above it. -->
        <a class="project-name" :href="withBase(`/projects/${project.slug}`)">{{ project.name }}</a>
        <ul v-if="repoLinks(project).length" class="project-repos" aria-label="Repositories">
          <li v-for="link in repoLinks(project)" :key="link.repo">
            <a
              class="repo-link"
              :class="{ 'repo-main': link.main }"
              :href="`https://github.com/${link.repo}`"
              target="_blank"
              rel="noopener"
            >
              <svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true">
                <path v-for="d in REPO_ICON" :key="d" :d="d" fill="currentColor" />
              </svg>
              {{ link.label }}
            </a>
          </li>
        </ul>
      </li>
    </ul>
  </section>
</template>
