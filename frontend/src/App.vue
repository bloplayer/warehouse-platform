<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import zhCn from 'element-plus/es/locale/lang/zh-cn'
import { ArrowRight, ChatDotRound, Coin, Connection, DataAnalysis, DataBoard, Grid, List, Lock, Setting, SwitchButton, User } from '@element-plus/icons-vue'
import { ApiError, clearCsrf, errorText, request } from './api'
import AdminWorkspace from './views/AdminWorkspace.vue'
import ChatView from './views/ChatView.vue'
import LoginView from './views/LoginView.vue'

interface Account { id: number; username: string; role: string }
const account = ref<Account | null>(null)
const starting = ref(true)
const startError = ref('')
const logoutError = ref('')
const menu = [
  { group: '工作台', items: [{ id: 'chat', label: '数据问答', icon: ChatDotRound }] },
  { group: '数据仓库', items: [
    { id: 'overview', label: '配置总览', icon: Grid }, { id: 'sources', label: '数据源', icon: Coin },
    { id: 'models', label: 'Spark 模型', icon: Connection }, { id: 'jobs', label: '同步任务', icon: List },
    { id: 'datasets', label: '已发布数据集', icon: DataBoard }, { id: 'metrics', label: '语义指标', icon: DataAnalysis },
  ] },
  { group: '平台管理', items: [
    { id: 'users', label: '用户与授权', icon: Lock }, { id: 'model', label: '推理模型', icon: Setting },
    { id: 'audit', label: '查询审计', icon: List },
  ] },
]
const admin = computed(() => account.value?.role === 'ADMIN')
const visibleMenu = computed(() => admin.value ? menu : menu.slice(0, 1))
const selected = ref('chat')
const selectedTitle = computed(() => menu.flatMap(group => group.items).find(item => item.id === selected.value)?.label)

function readRoute() {
  const requested = location.hash.replace(/^#\/?/, '')
  selected.value = visibleMenu.value.some(group => group.items.some(item => item.id === requested))
    ? requested : admin.value ? 'overview' : 'chat'
}

async function begin() {
  starting.value = true
  startError.value = ''
  try {
    account.value = await request<Account>('/auth/me')
    readRoute()
  } catch (error) {
    if (!(error instanceof ApiError && error.status === 401)) startError.value = errorText(error)
  } finally { starting.value = false }
}

function loggedIn(value: Account) {
  account.value = value
  readRoute()
}

function expired() {
  account.value = null
  clearCsrf()
}

async function logout() {
  logoutError.value = ''
  try {
    await request('/auth/logout', 'POST')
    expired()
  } catch (error) { logoutError.value = errorText(error) }
}
onMounted(() => {
  window.addEventListener('hashchange', readRoute)
  window.addEventListener('agent:expired', expired)
  void begin()
})
onUnmounted(() => {
  window.removeEventListener('hashchange', readRoute)
  window.removeEventListener('agent:expired', expired)
})
</script>

<template>
  <el-config-provider :locale="zhCn">
    <main v-if="starting" class="center-screen"><div class="loading-label">正在连接 Data Agent…</div></main>
    <main v-else-if="startError" class="center-screen">
      <section class="panel status-panel">
        <el-alert :title="startError" type="error" :closable="false" show-icon />
        <el-button type="primary" @click="begin">重试连接</el-button>
      </section>
    </main>
    <LoginView v-else-if="!account" @login="loggedIn" />
    <div v-else class="app-frame">
      <aside class="nav-rail">
        <a href="#/chat" class="brand">
          <span class="brand-mark"><DataAnalysis /></span>
          <span><strong>Data Agent</strong><small>数据仓库</small></span>
        </a>
        <nav aria-label="主导航">
          <section v-for="group in visibleMenu" :key="group.group" class="nav-group">
            <h2>{{ group.group }}</h2>
            <a
              v-for="item in group.items" :key="item.id" :href="`#/${item.id}`" class="nav-item"
              :class="{ active: selected === item.id }" :aria-current="selected === item.id ? 'page' : undefined"
            ><component :is="item.icon" />{{ item.label }}</a>
          </section>
        </nav>
        <div class="account">
          <span class="avatar"><User /></span>
          <span class="account-name"><strong>{{ account.username }}</strong><small>{{ admin ? '管理员' : '业务用户' }}</small></span>
          <button class="logout" title="退出登录" aria-label="退出登录" @click="logout"><SwitchButton /></button>
        </div>
      </aside>
      <div class="workspace">
        <header class="workspace-bar">
          <span class="workspace-label">工作空间</span><ArrowRight /><strong>{{ selectedTitle }}</strong>
        </header>
        <el-alert v-if="logoutError" class="shell-alert" :title="logoutError" type="error" @close="logoutError = ''" />
        <ChatView v-if="selected === 'chat'" />
        <AdminWorkspace v-else-if="admin" :page="selected" :key="selected" />
      </div>
    </div>
  </el-config-provider>
</template>
