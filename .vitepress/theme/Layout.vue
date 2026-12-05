<script setup>
import { computed, onMounted, ref, watch, watchEffect } from 'vue'
import { useData, useRoute, withBase } from 'vitepress'
import { data } from './content.data.js'
import { items, liveProblems, liveStatus, startLive } from './live.js'
import { loadToken } from './github.js'
import { openToken } from './dialogs.js'
import { noteNavigation } from './navigation.js'
import BackLink from './BackLink.vue'
import Home from './Home.vue'
import ProjectTitle from './ProjectTitle.vue'
import ProjectRepos from './ProjectRepos.vue'
import ProjectItems from './ProjectItems.vue'
import ItemPage from './ItemPage.vue'
import ArchivePage from './ArchivePage.vue'
import TodoPage from './TodoPage.vue'
import NewItemButton from './NewItemButton.vue'
import ItemDialog from './ItemDialog.vue'
import TokenDialog from './TokenDialog.vue'
import TodoDialog from './TodoDialog.vue'
import Toast from './Toast.vue'

const { site, frontmatter, page } = useData()
const route = useRoute()
const mounted = ref(false)

onMounted(() => {
  loadToken()
  startLive(site.value.themeConfig)
  mounted.value = true
})
watch(() => page.value.relativePath, noteNavigation)

const projectSlug = computed(() => page.value.relativePath.match(/^projects\/([^/]+)\.md$/)?.[1])

// The item id in the URL, from /items/12 or /items/archive/12. An item
// newer than the last deploy has no built page, so GitHub Pages serves the
// not-found page, which shows the item once it has been read from GitHub.
const itemId = computed(() => {
  const match = route.path.match(/\/items\/(?:archive\/)?([1-9]\d*)(?:\.html)?$/)
  return match ? Number(match[1]) : null
})

const item = computed(() => (itemId.value === null ? null : items.value.find((item) => item.id === itemId.value) ?? null))

// The description this page was built with, when this is the item's built page.
const builtDescription = computed(() => {
  if (page.value.isNotFound || !item.value) return null
  const url = '/' + page.value.relativePath.replace(/\.md$/, '')
  return data.items.find((built) => built.url === url && built.id === item.value.id)?.description ?? null
})

// The not-found page has its own title, so name the item instead.
watchEffect(() => {
  if (page.value.isNotFound && item.value) document.title = `${item.value.title} | ${site.value.title}`
}, { flush: 'post' })

const isHome = computed(() => frontmatter.value.layout === 'home')

// The item page's back button uses browser history. When that would leave
// the site, it links to the project page, or to the archive for archived
// items, which are not listed on their project page.
const itemBack = computed(() => {
  if (!item.value) return null
  if (item.value.archived) return { href: '/archive', label: 'Archive' }
  const project = data.projects.find((p) => p.slug === item.value.project)
  return { href: `/projects/${item.value.project}`, label: project?.name ?? item.value.project }
})

const currentProject = computed(() => projectSlug.value ?? item.value?.project ?? '')
</script>

<template>
  <div class="site">
    <header class="site-header">
      <a v-if="isHome" class="site-title" :href="withBase('/')">
        <img class="avatar" :src="withBase('/avatar.jpg')" alt="" />
        {{ site.title }}
      </a>
      <template v-else-if="projectSlug">
        <BackLink href="/" label="home" />
        <ProjectTitle :project="projectSlug" />
      </template>
      <BackLink v-else-if="itemBack" :href="itemBack.href" :label="itemBack.label" browser-back />
      <NewItemButton :project="currentProject" />
    </header>

    <main>
      <ul v-if="liveProblems.length" class="form-errors">
        <li v-for="problem in liveProblems" :key="problem">{{ problem }}</li>
      </ul>

      <ItemPage v-if="item" :item="item" :built-description="builtDescription" />
      <p v-else-if="itemId !== null && (!mounted || liveStatus === 'loading')" class="empty">Loading from GitHub…</p>
      <div v-else-if="page.isNotFound || itemId !== null" class="not-found">
        <h1>Not found</h1>
        <p><a :href="withBase('/')">Back home</a></p>
      </div>
      <Home v-else-if="frontmatter.layout === 'home'" />
      <ArchivePage v-else-if="frontmatter.layout === 'archive'" />
      <TodoPage v-else-if="frontmatter.layout === 'todo'" />
      <template v-else>
        <ProjectRepos v-if="projectSlug" />
        <article class="prose">
          <Content />
        </article>
        <ProjectItems v-if="projectSlug" :project="projectSlug" />
      </template>
    </main>

    <footer class="site-footer">
      <a v-if="!isHome" :href="withBase('/')">Home</a>
      <a :href="withBase('/todo')">Todo</a>
      <a :href="withBase('/archive')">Archive</a>
      <button type="button" class="link-button" @click="openToken">Token</button>
    </footer>

    <ItemDialog />
    <TokenDialog />
    <TodoDialog />
    <Toast />
  </div>
</template>
