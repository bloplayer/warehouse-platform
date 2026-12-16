<script setup lang="ts">
import { computed, defineAsyncComponent, ref } from 'vue'
import { DataAnalysis, Download, VideoPause } from '@element-plus/icons-vue'
import { download, errorText, request } from '../api'
import { cellLabel, dateLabel, isRunning, statusColor, statusLabel } from '../format'
import type { RecordData } from '../resources'
import RecordDetails from './RecordDetails.vue'

const ResultChart = defineAsyncComponent(() => import('./ResultChart.vue'))
const props = defineProps<{ turn: RecordData; cancelBusy: boolean }>()
const emit = defineEmits<{ cancel: [id: string]; denied: []; refresh: [turn: RecordData] }>()
const display = ref<'table' | 'bar' | 'line'>('table')
const chartBusy = ref(false)
const chartError = ref('')
const csvError = ref('')
const downloading = ref(false)
const result = computed(() => props.turn.result)
const rows = computed(() => (result.value?.rows || []) as unknown[][])
const columns = computed(() => (result.value?.columns || []) as { name: string; type: string }[])
const metricNotes = computed(() => {
  const notes = result.value?.metric_notes
  return Array.isArray(notes) ? notes.map(cellLabel).filter(Boolean) : notes ? [cellLabel(notes)] : []
})
const clarification = computed(() => typeof props.turn.clarification === 'string' ? props.turn.clarification : props.turn.clarification?.message)
const executionError = computed(() => {
  const error = props.turn.error || props.turn.failure_reason || result.value?.error
  return typeof error === 'string' ? error : error?.message
})
const time = computed(() => {
  const range = result.value?.time_range
  if (typeof range === 'string') return range
  if (range?.start && range?.end) return dateLabel(range.start) + ' 至 ' + dateLabel(range.end)
  return range ? cellLabel(range) : ''
})

async function csv() {
  downloading.value = true
  csvError.value = ''
  try { await download('/turns/' + props.turn.id + '/csv', '问数结果-' + props.turn.id + '.csv') }
  catch (error) {
    csvError.value = errorText(error)
    if (error instanceof Error && 'status' in error && error.status === 403) emit('denied')
  } finally { downloading.value = false }
}

async function showChart(kind: 'bar' | 'line') {
  chartBusy.value = true
  chartError.value = ''
  try {
    const current = await request<RecordData>('/turns/' + props.turn.id)
    emit('refresh', current)
    if (current.result && current.status !== 'DENIED') display.value = kind
  } catch (error) { chartError.value = errorText(error) }
  finally { chartBusy.value = false }
}
</script>

<template>
  <article class="turn">
    <div class="question"><span class="question-name">你</span><p>{{ turn.question }}</p></div>
    <section class="answer" :aria-busy="isRunning(turn.status)">
      <div class="answer-head">
        <span class="avatar assistant-avatar"><DataAnalysis /></span>
        <strong>Data Agent</strong>
        <el-tag size="small" :type="statusColor(turn.status)">{{ statusLabel(turn.status) }}</el-tag>
        <el-button v-if="isRunning(turn.status)" :icon="VideoPause" size="small" :loading="cancelBusy" @click="emit('cancel', turn.id)">取消执行</el-button>
      </div>
      <p v-if="turn.answer || clarification || executionError" class="answer-text">{{ turn.answer || clarification || executionError }}</p>
      <p v-else-if="isRunning(turn.status)" class="muted answer-text" role="status">正在获取查询结果…</p>
      <p v-else-if="turn.status === 'NO_DATA'" class="answer-text">当前条件下没有匹配数据。</p>
      <p v-else-if="turn.status === 'NO_PUBLISHED'" class="answer-text">当前没有可访问的已发布数据，请联系管理员。</p>
      <p v-else-if="turn.status === 'DENIED'" class="answer-text">当前账号无法访问本次查询结果。</p>

      <section v-if="result" class="query-result">
        <div v-if="result.dataset_name || result.dataset || result.updated_at || time || result.unit" class="result-meta">
          <span v-if="result.dataset_name || result.dataset || result.dataset_id">
            数据集 {{ cellLabel(result.dataset_name || result.dataset || result.dataset_id) }}
            <small v-if="result.dataset_version">· 版本 {{ result.dataset_version }}</small>
          </span>
          <span v-if="result.metric_version">指标版本 {{ result.metric_version }}</span>
          <span v-if="time">时间范围 {{ time }}</span>
          <span v-if="result.updated_at">数据更新 {{ dateLabel(result.updated_at) }}</span>
          <span v-if="result.unit">单位 {{ result.unit }}</span>
        </div>
        <el-alert v-if="result.truncated" title="结果已截断。表格、图表与导出仅包含已返回的行。" type="warning" :closable="false" show-icon />
        <div v-if="columns.length" class="result-table">
          <div class="result-tools">
            <span class="muted">返回 {{ result.row_count ?? rows.length }} 行</span>
            <div v-if="rows.length" class="result-actions">
              <div class="view-controls" role="group" aria-label="结果视图">
                <el-button size="small" :aria-pressed="display === 'table'" :type="display === 'table' ? 'primary' : 'default'"
                  @click="display = 'table'; chartError = ''">表格</el-button>
                <el-button size="small" :aria-pressed="display === 'bar'" :type="display === 'bar' ? 'primary' : 'default'"
                  :disabled="chartBusy" @click="showChart('bar')">柱状图</el-button>
                <el-button size="small" :aria-pressed="display === 'line'" :type="display === 'line' ? 'primary' : 'default'"
                  :disabled="chartBusy" @click="showChart('line')">折线图</el-button>
              </div>
              <el-button size="small" :icon="Download" :loading="downloading" @click="csv">CSV</el-button>
            </div>
          </div>
          <el-alert v-if="csvError" :title="csvError" type="error" @close="csvError = ''" />
          <el-alert v-if="chartError" :title="chartError" type="error" @close="chartError = ''" />
          <el-table v-if="display === 'table' || !rows.length" :data="rows" size="small" stripe max-height="400">
            <el-table-column v-for="(column, index) in columns" :key="index" :label="column.name" min-width="123" show-overflow-tooltip>
              <template #default="{ row }">{{ cellLabel(row[index]) }}</template>
            </el-table-column>
            <template #empty><el-empty :image-size="55" description="没有匹配的记录" /></template>
          </el-table>
          <ResultChart v-else :columns="columns" :rows="rows" :unit="result.unit" :kind="display" />
        </div>
        <details v-if="metricNotes.length || result.sql" class="execution-details">
          <summary>SQL 与统计口径</summary>
          <ul v-if="metricNotes.length"><li v-for="note in metricNotes" :key="note">{{ note }}</li></ul>
          <pre v-if="result.sql" class="sql-block">{{ result.sql }}</pre>
        </details>
      </section>

      <details v-if="turn.steps?.length || turn.request_id" class="execution-details">
        <summary>执行追踪</summary>
        <p v-if="turn.request_id">请求编号 <code>{{ turn.request_id }}</code></p>
        <RecordDetails v-if="turn.steps?.length" :record="{ steps: turn.steps }" />
      </details>
    </section>
  </article>
</template>
