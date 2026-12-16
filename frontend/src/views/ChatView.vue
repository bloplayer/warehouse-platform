<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref } from 'vue'
import { ArrowUp, ChatDotRound, DataAnalysis, Plus, Refresh } from '@element-plus/icons-vue'
import { errorText, request } from '../api'
import { dateLabel, isRunning } from '../format'
import type { RecordData } from '../resources'
import TurnCard from './TurnCard.vue'

interface Session { id: number; title?: string; created_at?: string; createdAt?: string }
const sessions = ref<Session[]>([])
const active = ref<Session>()
const turns = ref<RecordData[]>([])
const question = ref('')
const sessionLoading = ref(false)
const turnLoading = ref(false)
const sending = ref(false)
const cancelBusy = ref<string>()
const sessionError = ref('')
const turnError = ref('')
const scroll = ref<HTMLElement>()
let timer: ReturnType<typeof setTimeout> | undefined
let controller: AbortController | undefined
let pollController: AbortController | undefined
let alive = true
let retryKey: { question: string; session: number; key: string } | null = null

const running = computed(() => turns.value.some(turn => isRunning(turn.status)))
const canSend = computed(() => !sending.value && !turnLoading.value && !running.value && !!question.value.trim())

async function jump() {
  await nextTick()
  if (scroll.value) scroll.value.scrollTop = scroll.value.scrollHeight
}

function stopPolling() {
  clearTimeout(timer)
  pollController?.abort()
}

function poll(id: number) {
  stopPolling()
  if (!turns.value.some(turn => isRunning(turn.status))) return
  timer = setTimeout(async () => {
    pollController = new AbortController()
    const { signal } = pollController
    try {
      const updates = await Promise.all(turns.value.filter(turn => isRunning(turn.status))
        .map(turn => request<RecordData>('/turns/' + turn.id, 'GET', undefined, signal)))
      if (signal.aborted || !alive || id !== active.value?.id) return
      for (const update of updates) replaceTurn(update)
      if (updates.some(item => !isRunning(item.status))) void jump()
      poll(id)
    } catch (error) {
      if (!signal.aborted && id === active.value?.id) turnError.value = errorText(error)
    }
  }, 1300)
}

async function loadSessions(chooseFirst = false) {
  sessionLoading.value = true
  sessionError.value = ''
  try {
    sessions.value = await request<Session[]>('/sessions')
    if (chooseFirst && !active.value && sessions.value[0]) await select(sessions.value[0])
  } catch (error) { sessionError.value = errorText(error) }
  finally { sessionLoading.value = false }
}

async function select(session: Session) {
  stopPolling()
  controller?.abort()
  controller = new AbortController()
  const { signal } = controller
  active.value = session
  turns.value = []
  turnError.value = ''
  turnLoading.value = true
  try {
    const items = await request<RecordData[]>('/sessions/' + session.id + '/turns', 'GET', undefined, signal)
    if (signal.aborted || session.id !== active.value?.id) return
    turns.value = items
    await jump()
    poll(session.id)
  } catch (error) {
    if (!signal.aborted) turnError.value = errorText(error)
  } finally { if (!signal.aborted) turnLoading.value = false }
}

function fresh() {
  active.value = undefined
  turns.value = []
  question.value = ''
  turnError.value = ''
  turnLoading.value = false
  retryKey = null
  controller?.abort()
  stopPolling()
}

function replaceTurn(turn: RecordData) {
  const index = turns.value.findIndex(item => item.id === turn.id)
  if (index === -1) turns.value.push(turn)
  else turns.value[index] = turn
}

function refreshTurn(turn: RecordData) {
  const index = turns.value.findIndex(item => item.id === turn.id)
  if (index !== -1) turns.value[index] = turn
}

function submissionKey() {
  if (typeof crypto.randomUUID === 'function') return crypto.randomUUID()
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), value => value.toString(16).padStart(2, '0')).join('')
}

async function send() {
  if (!canSend.value) return
  const prompt = question.value.trim()
  sending.value = true
  turnError.value = ''
  try {
    if (!active.value) {
      active.value = await request<Session>('/sessions', 'POST', { title: prompt.slice(0, 42) })
      sessions.value.unshift(active.value)
      turns.value = []
    }
    const id = active.value.id
    if (retryKey?.session !== id || retryKey.question !== prompt) retryKey = { session: id, question: prompt, key: submissionKey() }
    const turn = await request<RecordData>('/sessions/' + id + '/turns', 'POST', { question: prompt, submissionKey: retryKey.key })
    replaceTurn(turn)
    question.value = ''
    retryKey = null
    poll(id)
    await jump()
  } catch (error) { turnError.value = errorText(error) }
  finally { sending.value = false }
}

async function cancel(id: string) {
  cancelBusy.value = id
  turnError.value = ''
  const session = active.value
  try {
    const turn = await request<RecordData>('/turns/' + id + '/cancel', 'POST', {})
    if (session && session.id === active.value?.id) {
      replaceTurn(turn)
      poll(session.id)
    }
  } catch (error) { turnError.value = errorText(error) }
  finally { cancelBusy.value = undefined }
}

function refreshTurns() { if (active.value) void select(active.value) }

function enter(event: KeyboardEvent) {
  if (event.key !== 'Enter' || event.shiftKey || event.isComposing) return
  event.preventDefault()
  void send()
}

onMounted(() => { void loadSessions(true) })
onUnmounted(() => { alive = false; controller?.abort(); stopPolling() })
</script>

<template>
  <main class="chat-layout">
    <aside class="session-rail">
      <div class="session-tools">
        <el-button type="primary" :icon="Plus" :disabled="sending" @click="fresh">新建会话</el-button>
        <el-button :icon="Refresh" aria-label="刷新会话" :loading="sessionLoading" @click="loadSessions(false)" />
      </div>
      <h2>历史会话</h2>
      <el-alert v-if="sessionError" :title="sessionError" type="error" :closable="false" />
      <p v-if="!sessions.length && !sessionLoading && !sessionError" class="muted session-empty">还没有历史会话</p>
      <button
        v-for="session in sessions" :key="session.id" type="button" class="session-link" :disabled="sending"
        :class="{ 'active-session': active?.id === session.id }" :aria-current="active?.id === session.id ? 'true' : undefined"
        @click="select(session)"
      >
        <ChatDotRound /><span><strong>{{ session.title || '未命名会话' }}</strong><small>{{ dateLabel(session.created_at || session.createdAt) }}</small></span>
      </button>
    </aside>

    <section class="chat-main">
      <div v-if="active" class="chat-title"><h1>{{ active.title || '未命名会话' }}</h1></div>
      <div ref="scroll" v-loading="turnLoading" class="chat-scroll" aria-label="会话内容">
        <div v-if="!turns.length && !turnLoading" class="chat-empty">
          <span class="empty-mark"><DataAnalysis /></span>
          <h1 v-if="!active">用中文询问业务数据</h1>
          <h2 v-else>开始提问</h2>
          <p>输入指标、时间范围和想查看的维度。可结合查询结果继续追问。</p>
        </div>
        <div v-else class="chat-content">
          <TurnCard v-for="turn in turns" :key="turn.id" :turn="turn" :cancel-busy="cancelBusy === turn.id" @cancel="cancel" @denied="refreshTurns" @refresh="refreshTurn" />
        </div>
      </div>
      <div class="composer-wrap">
        <div v-if="turnError" class="composer-error">
          <el-alert :title="turnError" type="error" :closable="false" show-icon />
          <el-button v-if="active" link type="primary" @click="refreshTurns">刷新会话结果</el-button>
        </div>
        <form class="composer" @submit.prevent="send">
          <el-input v-model="question" type="textarea" :autosize="{ minRows: 2, maxRows: 6 }" maxlength="2000"
            aria-label="输入业务问题" placeholder="输入业务问题…" resize="none" @keydown="enter" />
          <div class="composer-actions">
            <span>Enter 发送 · Shift + Enter 换行</span>
            <el-button type="primary" native-type="submit" :icon="ArrowUp" :disabled="!canSend" :loading="sending">发送</el-button>
          </div>
        </form>
      </div>
    </section>
  </main>
</template>
