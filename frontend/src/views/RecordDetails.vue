<script setup lang="ts">
import { computed } from 'vue'
import { cellLabel, dateLabel, statusColor, statusLabel } from '../format'
import type { RecordData } from '../resources'

const props = defineProps<{ record: RecordData }>()
const labels: Record<string, string> = {
  id: '编号', name: '名称', kind: '类型', revision: '版本', publishedRevision: '已发布版本', accountId: '用户编号',
  runId: '运行编号', jobId: '任务编号', datasetId: '数据集编号', requestId: '请求编号', userId: '用户编号',
  username: '用户', status: '状态', host: '主机', port: '端口', schema: 'Schema', database: '数据库',
  physicalTable: '仓库表', mode: '同步模式', sourceCutoff: '来源截止', publishedAt: '发布时间',
  createdAt: '创建时间', completedAt: '完成时间', finishedAt: '结束时间', updatedAt: '更新时间',
  attempt: '尝试次数', schedulerId: '调度编号', sparkApplicationId: 'Spark 应用编号',
  error: '失败原因', durationMs: '耗时（毫秒）', rows: '行数', rowCount: '行数', count: '行数',
  layer: '数仓分层', sql: 'Spark SQL', aggregation: '聚合方式', grain: '数据粒度',
  timezone: '时区', field: '聚合字段', denominatorField: '分母字段', timeField: '时间字段',
  description: '说明', dependsOn: '上游依赖', dimensions: '维度', synonyms: '同义词',
  schedule: 'Cron 调度', dataset: '数据集', publicationStep: '产出视图', enabled: '已启用',
  min: '最小值', max: '最大值', actual: '实际值', passed: '通过', column: '字段',
  columns: '字段', source: '来源', type: '类型', quality: '质量检查', log: '日志', lines: '文件前 21 行',
  message: '提示', detail: '执行详情', steps: '执行步骤', primaryKey: '主键字段',
  node: '步骤', duration_ms: '耗时（毫秒）', row_count: '返回行数', freshness: '数据更新时间',
  time_range: '时间范围', dataset_id: '数据集编号', dataset_version: '数据集版本', metric_id: '指标编号',
  metric_version: '指标版本', metric_notes: '统计口径', truncated: '结果截断',
}
const stepLabels: Record<string, string> = {
  understand: '理解问题', retrieve: '检索元数据', plan: '生成查询计划',
  execute: '执行只读查询', repair: '修复查询计划', explain: '生成回答',
}

function visible(key: string) {
  return !/^(password|api.?key|encrypted.+|secret|credentials?|token)$/i.test(key)
}

const entries = computed(() => Object.entries(props.record).filter(([key, value]) => visible(key) && value !== null && value !== undefined && value !== ''))

function format(key: string, value: unknown) {
  if (typeof value === 'boolean') return value ? '是' : '否'
  if (typeof value === 'string' && key === 'status') return statusLabel(value)
  if (typeof value === 'string' && key === 'node') return stepLabels[value] || value
  if (typeof value === 'string' && (/At$/.test(key) || key === 'sourceCutoff')) return dateLabel(value)
  return cellLabel(value)
}

function arrayIsRecords(value: unknown): value is RecordData[] {
  return Array.isArray(value) && value.length > 0 && value.every(item => item !== null && typeof item === 'object' && !Array.isArray(item))
}

function arrayColumns(value: RecordData[]) {
  return [...new Set(value.flatMap(row => Object.keys(row)))].filter(visible)
}
</script>

<template>
  <dl class="details-list">
    <div v-for="[key, value] in entries" :key="key" class="detail-entry">
      <dt>{{ labels[key] || key }}</dt>
      <dd>
        <el-tag v-if="key === 'status'" :type="statusColor(value)">{{ statusLabel(value) }}</el-tag>
        <el-table v-else-if="arrayIsRecords(value)" :data="value" size="small" max-height="280">
          <el-table-column v-for="column in arrayColumns(value)" :key="column" :label="labels[column] || column" min-width="100">
            <template #default="{ row }">{{ format(column, row[column]) }}</template>
          </el-table-column>
        </el-table>
        <pre v-else-if="key === 'lines' && Array.isArray(value)" class="sql-block">{{ value.join('\n') }}</pre>
        <el-table v-else-if="key === 'rows' && Array.isArray(value) && Array.isArray(record.columns) && record.columns.length"
          :data="value" size="small" max-height="300">
          <el-table-column v-for="(column, index) in record.columns" :key="index" :label="column.name || cellLabel(column)" min-width="105">
            <template #default="{ row }">{{ cellLabel(row[index]) }}</template>
          </el-table-column>
        </el-table>
        <span v-else-if="Array.isArray(value)">{{ value.map(cellLabel).join('、') || '—' }}</span>
        <RecordDetails v-else-if="value && typeof value === 'object'" :record="value" />
        <pre v-else-if="['sql', 'log', 'logs', 'error'].includes(key)" class="sql-block">{{ value }}</pre>
        <span v-else>{{ format(key, value) }}</span>
      </dd>
    </div>
  </dl>
</template>
