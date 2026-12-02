<script setup>
import { computed, onMounted, watch } from 'vue'
import { useData, withBase } from 'vitepress'
import { data } from './content.data.js'
import { useItems } from './localChanges.js'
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
const items = useItems()

onMounted(loadToken)
watch(() => page.value.relativePath, noteNavigation)

const projectSlug = computed(() => page.value.relativePath.match(/^projects\/([^/]+)\.md$/)?.[1])

// Match the page to the built item by path, then show its latest local version.
const item = computed(() => {
  const url = '/' + page.value.relativePath.replace(/\.md$/, '')
  const built = data.items.find((item) => item.url === url)
  return built && items.value.find((item) => item.id === built.id)
})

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
      <div v-if="page.isNotFound" class="not-found">
        <h1>Not found</h1>
        <p><a :href="withBase('/')">Back home</a></p>
      </div>
      <Home v-else-if="frontmatter.layout === 'home'" />
      <ArchivePage v-else-if="frontmatter.layout === 'archive'" />
      <TodoPage v-else-if="frontmatter.layout === 'todo'" />
      <ItemPage v-else-if="item" :item="item" />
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
