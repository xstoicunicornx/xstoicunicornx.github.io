<script setup>
import { computed } from 'vue'
import { useData } from 'vitepress'
import { REPO_ICON } from './octicons.js'
import { repoLinks } from './repos.js'

// Boxed repo links at the top of a project page, from its repo/repos
// frontmatter. The main repo comes first and is highlighted.
const { frontmatter } = useData()

// For a personal project the title already links to the main repo, so it is
// left out. An org project may have no main repo, in which case none is highlighted.
const links = computed(() =>
  repoLinks(frontmatter.value).filter((link) => !link.main || frontmatter.value.org)
)
</script>

<template>
  <nav v-if="links.length" class="repo-box" aria-label="Repositories">
    <ul class="repo-links">
      <li v-for="link in links" :key="link.repo">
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
  </nav>
</template>
