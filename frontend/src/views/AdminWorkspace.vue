<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ArrowRight, Check, Plus, Refresh, Search, Upload } from '@element-plus/icons-vue'
import { errorText, notifySaved, request } from '../api'
import { cellLabel, dateLabel, isRunning, statusColor, statusLabel } from '../format'
import { aiFields, cleanPayload, normalizeFilters, resources } from '../resources'
import type { Field, RecordData } from '../resources'
import FormFields from './FormFields.vue'
import RecordDetails from './RecordDetails.vue'

const props = defineProps<{ page: string }>()
const info = computed(() => resources[props.page])
const loading = ref(false)
const busy = ref(false)
const error = ref('')
const modalError = ref('')
const rows = ref<RecordData[]>([])
const setup = ref<RecordData>({})
const search = ref('')
const editing = ref<RecordData | null>(null)
const editorOpen = ref(false)
const form = ref<RecordData>({})
const ai = ref<RecordData>({})
const aiTest = ref('')
const sources = ref<RecordData[]>([])
const datasets = ref<RecordData[]>([])
const models = ref<RecordData[]>([])
const dialog = ref('')
const selected = ref<RecordData>({})
const details = ref<RecordData>({})
const detailRows = ref<RecordData[]>([])
const detailLoading = ref(false)
const fileInput = ref<HTMLInputElement>()
const fileName = ref('')
const tableName = ref('')
const grantIds = ref<number[]>([])
const start = ref('')
const end = ref('')
const runId = ref('')
const checkForm = ref<RecordData>({})
let runPoll: ReturnType<typeof setTimeout> | undefined
let alive = true

const path = (resource: string, id?: number | string) => '/admin/' + resource + (id === undefined ? '' : '/' + encodeURIComponent(id))
const choices = (records: RecordData[]) => records.map(row => ({ value: row.id as number, label: String(row.name || row.id) }))
const fromFile = (kind: string) => ['CSV', 'PARQUET'].includes(kind)
const catalog = computed(() => datasets.value.find(row => row.id === form.value.datasetId))
const catalogColumns = computed(() => (catalog.value?.columns || []).map((column: RecordData) => String(column.name)) as string[])
const visibleRows = computed(() => {
  const term = search.value.trim().toLocaleLowerCase()
  if (!term) return rows.value
  return rows.value.filter(row => [row.name, row.username, row.id, row.requestId, row.status, row.kind].some(value => String(value || '').toLocaleLowerCase().includes(term)))
})
const tableOptions = computed(() => detailRows.value.map(row => {
  const name = String(row.qualifiedName ?? row.qualified ?? row.table ?? (row.schema && row.name ? row.schema + '.' + row.name : row.name) ?? row)
  return { value: name, label: name }
}))
const validationFields = computed<Field[]>(() => [
  { key: 'dateFrom', label: '开始日期（含）', hint: 'YYYY-MM-DD，两端日期一起填写。' },
  { key: 'dateTo', label: '结束日期（不含）', hint: 'YYYY-MM-DD' },
  { key: 'grain', label: '时间粒度', kind: 'select', options: ['day', 'week', 'month', 'quarter', 'year'] },
  { key: 'dimensions', label: '分组维度', kind: 'multi', options: selected.value.dimensions || [] },
  { key: 'referenceSql', label: '参考 SQL（可选）', kind: 'textarea', hint: '用 dataset 表示当前发布快照。可使用 COUNT、SUM、AVG、MIN、MAX、字段比较和 GROUP BY。参考查询的列和排序应与预期结果一致。' },
  { key: 'expected', label: '人工确认的基准结果', kind: 'textarea', required: true, hint: '输入预期结果的 JSON 行数组，例：[["2026-07-01",42]]。按实际输出列顺序填写。' },
])
const fields = computed<Field[]>(() => (info.value?.fields || []).map(field => {
  if (field.key === 'sourceId') return { ...field, options: choices(sources.value) }
  if (field.key === 'additionalInputs') return { ...field, fields: field.fields?.map(child =>
    child.key === 'sourceId' ? { ...child, options: choices(sources.value) } : child) }
  if (field.key === 'modelIds') return { ...field, options: choices(models.value) }
  if (field.key === 'datasetId') return { ...field, options: choices(datasets.value) }
  if (props.page === 'metrics' && ['timeField', 'field', 'denominatorField', 'dimensions'].includes(field.key) && catalogColumns.value.length) {
    return { ...field, kind: field.key === 'dimensions' ? 'multi' : 'select', options: catalogColumns.value }
  }
  if (field.key === 'filters' && catalogColumns.value.length) {
    return { ...field, fields: field.fields?.map(child => child.key === 'field'
      ? { ...child, kind: 'select', options: catalogColumns.value } : child) }
  }
  return field
}))

watch(() => form.value.sourceId, id => {
  form.value.sourceKind = sources.value.find(row => row.id === id)?.kind
})
watch(() => form.value.kind, (kind, previous) => {
  if (!previous || kind === previous || props.page !== 'sources' || !editorOpen.value) return
  if (kind === 'MYSQL') form.value.port = 3306
  if (kind === 'POSTGRESQL') form.value.port = 5432
  if (fromFile(kind)) {
    form.value.fileId = undefined
    fileName.value = ''
  }
})
watch(dialog, value => {
  if (value !== 'run') clearTimeout(runPoll)
})

const checklist = [
  { key: 'sourceConnected', label: '连接数据源', text: '连接数据库或上传文件。', page: 'sources' },
  { key: 'metadataSynced', label: '配置同步任务', text: '确认表结构，设置采集字段并运行任务。', page: 'jobs' },
  { key: 'published', label: '发布数据集', text: '查看运行品质与发布版本。', page: 'datasets' },
  { key: 'modelConfigured', label: '配置推理模型', text: '填写模型连接并测试。', page: 'model' },
  { key: 'firstGrant', label: '分配数据权限', text: '为业务用户授权已发布数据集。', page: 'users' },
]
const completed = computed(() => checklist.filter(item => setup.value[item.key]).length)

async function load() {
  loading.value = true
  error.value = ''
  try {
    if (props.page === 'overview') setup.value = await request(path('setup'))
    else if (props.page === 'model') {
      const config = await request<RecordData | null>(path('model'))
      ai.value = { timeoutMs: 15000, timezone: 'Asia/Shanghai', ...config, apiKey: '' }
    } else {
      rows.value = await request<RecordData[]>(path(props.page))
      if (props.page === 'jobs') {
        const [sourceList, modelList] = await Promise.all([request<RecordData[]>(path('sources')), request<RecordData[]>(path('models'))])
        sources.value = sourceList
        models.value = modelList
      }
      if (['metrics', 'users'].includes(props.page)) datasets.value = await request(path('datasets'))
    }
  } catch (cause) { error.value = errorText(cause) }
  finally { loading.value = false }
}

onMounted(load)
onUnmounted(() => { alive = false; clearTimeout(runPoll) })

function openEditor(row?: RecordData) {
  editing.value = row ?? null
  form.value = JSON.parse(JSON.stringify({ ...info.value?.defaults, ...row }))
  if (props.page === 'models') form.value.parameters = JSON.stringify(row?.params || {}, null, 2)
  if (props.page === 'sources') form.value.password = ''
  if (props.page === 'jobs') {
    form.value.timestampField = row?.cursor?.timestampField
    form.value.keyField = row?.cursor?.keyField
    form.value.sourceKind = sources.value.find(option => option.id === row?.sourceId)?.kind
  }
  if (props.page === 'metrics') {
    form.value.filters = (form.value.filters || []).map((filter: RecordData) => ({
      ...filter, value: typeof filter.value === 'string' ? filter.value : JSON.stringify(filter.value),
    }))
  }
  modalError.value = ''
  fileName.value = ''
  if (fileInput.value) fileInput.value.value = ''
  editorOpen.value = true
}

async function save() {
  busy.value = true
  modalError.value = ''
  try {
    const body = cleanPayload(fields.value, form.value)
    if (props.page === 'models') {
      try { body.params = JSON.parse(body.parameters || '{}') } catch { throw new Error('SQL 参数必须是有效的 JSON 对象。') }
      delete body.parameters
    }
    if (props.page === 'sources' && fromFile(form.value.kind)) {
      if (!form.value.fileId) throw new Error('请上传此数据源使用的文件。')
      body.fileId = form.value.fileId
    }
    if (props.page === 'jobs') {
      if (body.mode === 'INCREMENTAL') body.cursor = { timestampField: body.timestampField, keyField: body.keyField }
      delete body.timestampField
      delete body.keyField
    }
    if (props.page === 'metrics') body.filters = normalizeFilters(body.filters || [])
    await request(path(props.page, editing.value?.id), editing.value ? 'PUT' : 'POST', body)
    editorOpen.value = false
    notifySaved()
    await load()
  } catch (cause) { modalError.value = errorText(cause) }
  finally { busy.value = false }
}

async function upload(event: Event) {
  const input = event.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) return
  busy.value = true
  modalError.value = ''
  try {
    const payload = new FormData()
    payload.append('file', file)
    const uploaded = await request<{ fileId: string | number }>(path('uploads'), 'POST', payload)
    form.value.fileId = uploaded.fileId
    fileName.value = file.name
    notifySaved('文件已上传')
  } catch (cause) { modalError.value = errorText(cause) }
  finally { busy.value = false }
}

async function saveAi(test = false) {
  busy.value = true
  error.value = ''
  aiTest.value = ''
  const body = cleanPayload(aiFields, ai.value)
  try {
    if (test) {
      const result = await request<{ status: string; message: string; duration_ms?: number }>(path('model/test'), 'POST', body)
      if (result.status !== 'SUCCESS') throw new Error(result.message || '模型连接测试失败。')
      aiTest.value = result.message || '已成功连接推理模型。'
    } else {
      await request(path('model'), 'PUT', body)
      notifySaved()
      await load()
    }
  } catch (cause) { error.value = errorText(cause) }
  finally { busy.value = false }
}

function openDialog(type: string, row: RecordData) {
  dialog.value = type
  selected.value = row
  details.value = {}
  detailRows.value = []
  modalError.value = ''
}

async function action(endpoint: string, body: unknown, message: string) {
  busy.value = true
  error.value = ''
  try { await request(endpoint, 'POST', body); notifySaved(message); await load() }
  catch (cause) { error.value = errorText(cause) }
  finally { busy.value = false }
}

async function listDetails(type: string, row: RecordData, endpoint: string) {
  openDialog(type, row)
  detailLoading.value = true
  try { detailRows.value = await request(endpoint) }
  catch (cause) { modalError.value = errorText(cause) }
  finally { detailLoading.value = false }
}

async function inspectSource(row: RecordData) {
  tableName.value = ''
  openDialog('tables', row)
  detailLoading.value = true
  try {
    const result = await request<RecordData | RecordData[]>(path('sources', row.id) + '/tables')
    detailRows.value = Array.isArray(result) ? result : result.tables || []
    if (!Array.isArray(result) && (result.lines || result.message || !result.tables)) {
      const { tables, ...rest } = result
      details.value = rest
    }
  } catch (cause) { modalError.value = errorText(cause) }
  finally { detailLoading.value = false }
}

async function preview() {
  if (!tableName.value) return
  modalError.value = ''
  detailLoading.value = true
  try { details.value = await request(path('sources', selected.value.id) + '/tables?table=' + encodeURIComponent(tableName.value)) }
  catch (cause) { modalError.value = errorText(cause) }
  finally { detailLoading.value = false }
}

function newRun(row: RecordData) {
  start.value = ''
  end.value = ''
  openDialog('submitRun', row)
}

async function submitRun() {
  busy.value = true
  modalError.value = ''
  try {
    const body: RecordData = {}
    if (start.value) body.start = new Date(start.value).toISOString()
    if (end.value) body.end = new Date(end.value).toISOString()
    if (body.start && body.end && body.start >= body.end) throw new Error('开始时间必须早于结束时间。')
    const run = await request<RecordData>(path('jobs', selected.value.id) + '/runs', 'POST', body)
    notifySaved('运行已提交')
    await inspectRun(run)
  } catch (cause) { modalError.value = errorText(cause) }
  finally { busy.value = false }
}

async function inspectRun(row: RecordData) {
  openDialog('run', row)
  detailLoading.value = true
  await readRun(row.id)
}

async function readRun(id: string) {
  clearTimeout(runPoll)
  try {
    const run = await request<RecordData>(path('runs', id))
    if (!alive || dialog.value !== 'run' || selected.value.id !== id) return
    details.value = run
    modalError.value = ''
    if (isRunning(run.status)) runPoll = setTimeout(() => { void readRun(id) }, 1800)
  } catch (cause) { modalError.value = errorText(cause) }
  finally { detailLoading.value = false }
}

async function retryRun() {
  busy.value = true
  modalError.value = ''
  try {
    const result = await request<RecordData>(path('runs', selected.value.id) + '/retry', 'POST', {})
    notifySaved('已提交重试')
    await inspectRun(result)
  } catch (cause) { modalError.value = errorText(cause) }
  finally { busy.value = false }
}

function openPublish(row: RecordData) {
  runId.value = row.runId || ''
  openDialog('publish', row)
}

async function publishDataset() {
  if (!runId.value) return
  busy.value = true
  modalError.value = ''
  try {
    await request(path('datasets', selected.value.id) + '/publish', 'POST', { runId: runId.value.trim() })
    dialog.value = ''
    notifySaved('数据集已发布')
    await load()
  } catch (cause) { modalError.value = errorText(cause) }
  finally { busy.value = false }
}

async function openGrants(row: RecordData) {
  openDialog('grants', row)
  grantIds.value = []
  detailLoading.value = true
  try {
    grantIds.value = (await request<{ datasetIds: number[] }>(path('users', row.id) + '/grants')).datasetIds
  } catch (cause) { modalError.value = errorText(cause) }
  finally { detailLoading.value = false }
}

async function saveGrants() {
  busy.value = true
  modalError.value = ''
  try {
    await request(path('users', selected.value.id) + '/grants', 'PUT', { datasetIds: grantIds.value })
    dialog.value = ''
    notifySaved('授权已更新')
  } catch (cause) { modalError.value = errorText(cause) }
  finally { busy.value = false }
}

async function toggleUser(row: RecordData) {
  busy.value = true
  error.value = ''
  try {
    await request(path('users', row.id), 'PATCH', { enabled: !row.enabled })
    notifySaved(row.enabled ? '账号已停用' : '账号已启用')
    await load()
  } catch (cause) { error.value = errorText(cause) }
  finally { busy.value = false }
}

function inspect(row: RecordData) { openDialog('detail', row); details.value = row }

function openValidation(row: RecordData) {
  checkForm.value = { dimensions: [], grain: row.grain || '' }
  openDialog('validate', row)
}

async function validateMetric() {
  busy.value = true
  modalError.value = ''
  details.value = {}
  try {
    const { expected, dateFrom, dateTo, dimensions, grain } = checkForm.value
    let expectedRows: unknown
    try { expectedRows = JSON.parse(expected) } catch { throw new Error('预期结果必须是合法的 JSON 行数组。') }
    if (!Array.isArray(expectedRows) || !expectedRows.every(Array.isArray)) throw new Error('请提供二维结果数组。')
    if (Boolean(dateFrom) !== Boolean(dateTo)) throw new Error('请同时填写开始日期和结束日期。')
    const query: RecordData = { dimensions }
    if (grain) query.grain = grain
    if (dateFrom && dateTo) Object.assign(query, { date_from: dateFrom, date_to: dateTo })
    details.value = await request(path('metrics', selected.value.id) + '/validate', 'POST', { expectedRows, query, referenceSql: checkForm.value.referenceSql })
  } catch (cause) { modalError.value = errorText(cause) }
  finally { busy.value = false }
}

function columnText(key: string, row: RecordData, format?: string) {
  const value = row[key] ?? row[key.replace(/[A-Z]/g, letter => '_' + letter.toLowerCase())]
    ?? (key === 'rowCount' ? row.detail?.rows : key === 'durationMs' ? row.detail?.durationMs ?? row.detail?.duration_ms : undefined)
  if (key === 'role') return value === 'ADMIN' ? '管理员' : '业务用户'
  if (key === 'enabled') return value ? '已启用' : '已停用'
  if (format === 'date') return dateLabel(value)
  if (Array.isArray(value)) return value.join('、') || '—'
  return cellLabel(value)
}

const titles: Record<string, string> = {
  tables: '来源表和预览', runs: '任务运行记录', run: '运行详情', submitRun: '提交运行',
  versions: '版本历史', grants: '数据集授权', detail: '详情', publish: '发布数据集', validate: '指标基准验收',
}
</script>

<template>
  <main class="page admin-page">
    <template v-if="page === 'overview'">
      <header class="page-heading">
        <div><h1>配置总览</h1><p>完成数据接入、发布和授权后，即可在数据问答中使用团队指标。</p></div>
        <el-button :icon="Refresh" :loading="loading" @click="load">刷新状态</el-button>
      </header>
      <el-alert v-if="error" class="inline-alert" :title="error" type="error" :closable="false" show-icon />
      <section v-loading="loading" class="panel onboarding">
        <div class="onboarding-head">
          <h2>部署进度</h2><span><strong>{{ completed }}</strong> / {{ checklist.length }} 项完成</span>
        </div>
        <progress :value="completed" :max="checklist.length" aria-label="部署进度" />
        <ol>
          <li v-for="(item, index) in checklist" :key="item.key">
            <span class="step-dot" :class="{ done: setup[item.key] }"><Check v-if="setup[item.key]" /><template v-else>{{ index + 1 }}</template></span>
            <div><strong>{{ item.label }}</strong><p>{{ item.text }}</p></div>
            <a :href="`#/${item.page}`">前往配置 <ArrowRight /></a>
          </li>
        </ol>
      </section>
    </template>
    <template v-else-if="page === 'model'">
      <header class="page-heading"><div><h1>推理模型</h1><p>设置支持 OpenAI Chat Completions 协议的模型服务。</p></div></header>
      <el-alert v-if="error" class="inline-alert" :title="error" type="error" :closable="false" show-icon />
      <el-alert v-if="aiTest" class="inline-alert" :title="aiTest" type="success" :closable="false" show-icon />
      <section v-loading="loading" class="panel form-panel">
        <el-form label-position="top" @submit.prevent="saveAi(false)">
          <FormFields :fields="aiFields" :form="ai" />
          <div class="form-actions">
            <el-button :loading="busy" @click="saveAi(true)">测试连接</el-button>
            <el-button type="primary" native-type="submit" :loading="busy">保存配置</el-button>
          </div>
        </el-form>
      </section>
    </template>
    <template v-else-if="info">
      <header class="page-heading">
        <div><h1>{{ info.title }}</h1><p>{{ info.description }}</p></div>
        <el-button v-if="info.create" type="primary" :icon="Plus" @click="openEditor()">{{ info.create }}</el-button>
      </header>
      <el-alert v-if="error" class="inline-alert" :title="error" type="error" :closable="false" show-icon />
      <section v-loading="loading" class="panel resource-panel">
        <div class="table-tools">
          <el-input v-model="search" aria-label="筛选记录" placeholder="筛选当前列表" :prefix-icon="Search" clearable />
          <el-button :icon="Refresh" :loading="loading" @click="load">刷新</el-button>
        </div>
        <el-table :data="visibleRows" stripe>
          <el-table-column v-for="column in info.columns" :key="column.key" :label="column.label" min-width="126">
            <template #default="{ row }">
              <el-tag v-if="column.format === 'status'" :type="statusColor(row.status)">{{ statusLabel(row.status) }}</el-tag>
              <span v-else>{{ columnText(column.key, row, column.format) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="操作" :min-width="['sources', 'jobs'].includes(page) ? 245 : 220">
            <template #default="{ row }">
              <div class="row-actions">
                <el-button v-if="info.fields && page !== 'users'" link type="primary" @click="openEditor(row)">编辑</el-button>
                <template v-if="page === 'sources'">
                  <el-button link type="primary" :disabled="busy" @click="action(path('sources', row.id) + '/test', {}, '数据源连接通过')">测试</el-button>
                  <el-button link type="primary" @click="inspectSource(row)">表与预览</el-button>
                </template>
                <template v-if="page === 'jobs'">
                  <el-button link type="primary" @click="newRun(row)">运行</el-button>
                  <el-button link type="primary" @click="listDetails('runs', row, path('jobs', row.id) + '/runs')">运行记录</el-button>
                </template>
                <el-button v-if="['models', 'datasets', 'metrics'].includes(page)" link type="primary"
                  @click="listDetails('versions', row, path(page, row.id) + '/versions')">版本</el-button>
                <el-button v-if="page === 'metrics'" link type="primary" :disabled="busy"
                  @click="action(path('metrics', row.id) + '/publish', {}, '指标已发布')">发布</el-button>
                <el-button v-if="page === 'metrics'" link type="primary" @click="openValidation(row)">基准验收</el-button>
                <template v-if="page === 'datasets'">
                  <el-button link type="primary" @click="inspect(row)">字段</el-button>
                  <el-button link type="primary" @click="openPublish(row)">发布</el-button>
                </template>
                <template v-if="page === 'users'">
                  <el-button v-if="row.role !== 'ADMIN'" link type="primary" @click="openGrants(row)">授权</el-button>
                  <el-button link :type="row.enabled ? 'danger' : 'primary'" :disabled="busy" @click="toggleUser(row)">
                    {{ row.enabled ? '停用' : '启用' }}
                  </el-button>
                </template>
                <el-button v-if="page === 'audit'" link type="primary" @click="inspect(row)">详情</el-button>
              </div>
            </template>
          </el-table-column>
          <template #empty><el-empty :image-size="76" :description="loading ? '正在载入' : error ? '加载失败' : search ? '没有匹配的记录' : info.empty" /></template>
        </el-table>
      </section>
    </template>

    <el-dialog v-model="editorOpen" :title="editing ? '编辑' + (info?.title || '') : info?.create" width="min(760px, 95vw)" :close-on-click-modal="false">
      <el-alert v-if="modalError" class="inline-alert" :title="modalError" type="error" :closable="false" show-icon />
      <el-form label-position="top" @submit.prevent="save">
        <FormFields :fields="fields" :form="form" />
        <el-form-item v-if="page === 'sources' && fromFile(form.kind)" label="上传源文件" required>
          <input ref="fileInput" hidden type="file" :accept="form.kind === 'CSV' ? '.csv' : '.parquet'" @change="upload">
          <el-button :icon="Upload" :loading="busy" @click="fileInput?.click()">选择并上传</el-button>
          <span class="uploaded-file">{{ fileName || (form.fileId ? '已关联文件' : '未选择文件') }}</span>
        </el-form-item>
        <p v-if="page === 'metrics' && catalogColumns.length" class="field-hint">可用字段 {{ catalogColumns.join('、') }}</p>
        <div class="form-actions">
          <el-button :disabled="busy" @click="editorOpen = false">取消</el-button>
          <el-button type="primary" native-type="submit" :loading="busy">保存</el-button>
        </div>
      </el-form>
    </el-dialog>

    <el-dialog :model-value="!!dialog" :title="titles[dialog]" width="min(820px, 95vw)" :close-on-click-modal="false" @update:model-value="dialog = ''">
      <div v-loading="detailLoading" class="dialog-body">
        <el-alert v-if="modalError" class="inline-alert" :title="modalError" type="error" :closable="false" show-icon />
        <template v-if="dialog === 'tables'">
          <div v-if="!fromFile(selected.kind)" class="detail-toolbar">
            <el-select v-model="tableName" aria-label="来源表" filterable allow-create default-first-option placeholder="选择或输入来源表名">
              <el-option v-for="table in tableOptions" :key="table.value" :label="table.label" :value="table.value" />
            </el-select>
            <el-button type="primary" :disabled="!tableName" @click="preview">查看字段和样例</el-button>
            <el-button :icon="Refresh" @click="inspectSource(selected)">刷新表列表</el-button>
          </div>
          <el-button v-else :icon="Refresh" @click="inspectSource(selected)">刷新文件预览</el-button>
          <RecordDetails v-if="Object.keys(details).length" :record="details" />
          <el-empty v-else-if="!detailLoading" :image-size="68" description="请选择来源表以查看结构和样例" />
        </template>
        <template v-else-if="dialog === 'runs'">
          <el-table :data="detailRows" size="small">
            <el-table-column prop="id" label="运行编号" min-width="220" />
            <el-table-column label="状态" width="125"><template #default="{ row }"><el-tag :type="statusColor(row.status)">{{ statusLabel(row.status) }}</el-tag></template></el-table-column>
            <el-table-column label="提交时间" min-width="160"><template #default="{ row }">{{ dateLabel(row.createdAt) }}</template></el-table-column>
            <el-table-column prop="attempt" label="尝试次数" width="105" />
            <el-table-column label="操作" width="110"><template #default="{ row }"><el-button link type="primary" @click="inspectRun(row)">运行详情</el-button></template></el-table-column>
            <template #empty><el-empty :image-size="68" description="还没有运行记录" /></template>
          </el-table>
        </template>
        <template v-else-if="dialog === 'run' || dialog === 'detail'">
          <RecordDetails :record="details" />
          <div v-if="dialog === 'run'" class="form-actions">
            <el-button :icon="Refresh" @click="readRun(selected.id)">刷新运行状态</el-button>
            <el-button v-if="details.status === 'FAILED'" type="primary" :loading="busy" @click="retryRun">重试运行</el-button>
          </div>
        </template>
        <template v-else-if="dialog === 'versions'">
          <el-empty v-if="!detailRows.length && !detailLoading" :image-size="68" description="没有版本记录" />
          <details v-for="(version, index) in detailRows" :key="version.id || index" class="version-entry">
            <summary>版本 {{ version.revision ?? version.version ?? version.id ?? detailRows.length - index }} · {{ dateLabel(version.publishedAt || version.createdAt) }}</summary>
            <RecordDetails :record="version" />
          </details>
        </template>
        <el-form v-else-if="dialog === 'submitRun'" label-position="top" @submit.prevent="submitRun">
          <p>可指定补跑时间范围。留空时按任务的常规采集范围运行。</p>
          <div class="form-grid">
            <el-form-item label="开始时间（本地时间）"><input v-model="start" class="datetime-input" type="datetime-local" aria-label="开始时间"></el-form-item>
            <el-form-item label="结束时间（本地时间）"><input v-model="end" class="datetime-input" type="datetime-local" aria-label="结束时间"></el-form-item>
          </div>
          <div class="form-actions"><el-button type="primary" native-type="submit" :loading="busy">提交运行</el-button></div>
        </el-form>
        <el-form v-else-if="dialog === 'publish'" label-position="top" @submit.prevent="publishDataset">
          <el-form-item label="通过质量验收的运行编号"><el-input v-model="runId" aria-label="运行编号" required /></el-form-item>
          <el-button type="primary" native-type="submit" :disabled="!runId.trim()" :loading="busy">确认发布</el-button>
        </el-form>
        <el-form v-else-if="dialog === 'validate'" label-position="top" @submit.prevent="validateMetric">
          <FormFields :form="checkForm" :fields="validationFields" />
          <el-button type="primary" native-type="submit" :loading="busy">与基准结果比较</el-button>
          <el-alert v-if="typeof details.matches === 'boolean'" class="validation-alert" :type="details.matches ? 'success' : 'warning'"
            :title="details.matches ? '查询结果与基准一致' : '查询结果与基准不一致，或查询未完整执行'" :closable="false" show-icon />
          <RecordDetails v-if="details.result" :record="details.result" />
        </el-form>
        <template v-else-if="dialog === 'grants'">
          <p>选择 {{ selected.username }} 可以访问的数据集。</p>
          <el-empty v-if="!datasets.length" :image-size="68" description="请先发布数据集" />
          <el-checkbox-group v-else v-model="grantIds" class="grant-list">
            <el-checkbox v-for="dataset in datasets" :key="dataset.id" :value="dataset.id">{{ dataset.name }}</el-checkbox>
          </el-checkbox-group>
          <div class="form-actions"><el-button type="primary" :disabled="detailLoading || !!modalError" :loading="busy" @click="saveGrants">保存授权</el-button></div>
        </template>
      </div>
    </el-dialog>
  </main>
</template>
