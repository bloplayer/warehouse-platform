<script setup lang="ts">
import { computed, onUnmounted, ref, shallowRef, watch } from 'vue'
import { BarChart, LineChart } from 'echarts/charts'
import type { BarSeriesOption, LineSeriesOption } from 'echarts/charts'
import { GridComponent, TooltipComponent } from 'echarts/components'
import { init, use } from 'echarts/core'
import type { ComposeOption, EChartsType } from 'echarts/core'
import type { GridComponentOption, TooltipComponentOption } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import { cellLabel } from '../format'

interface Column { name: string; type: string }
type Option = ComposeOption<BarSeriesOption | LineSeriesOption | GridComponentOption | TooltipComponentOption>
const props = defineProps<{ columns: Column[]; rows: unknown[][]; unit?: string; kind: 'bar' | 'line' }>()
use([BarChart, LineChart, GridComponent, TooltipComponent, CanvasRenderer])

const container = ref<HTMLElement>()
const chart = shallowRef<EChartsType>()
let observer: ResizeObserver | undefined
const x = ref<number>()
const y = ref<number>()
const numeric = /^(TINYINT|SMALLINT|MEDIUMINT|INT|INTEGER|BIGINT|LONG|SHORT|BYTE|DEC|DECIMAL|NUMBER|NUMERIC|DOUBLE|REAL|FLOAT)/i
const temporal = /^(DATE|TIME)/i

const yOptions = computed(() => props.columns.map((column, index) => ({ ...column, index })).filter(column => numeric.test(column.type)))
const xOptions = computed(() => props.columns.map((column, index) => ({ ...column, index }))
  .filter(column => props.kind === 'bar' ? !numeric.test(column.type) : temporal.test(column.type)))

watch([xOptions, yOptions], () => {
  if (!xOptions.value.some(column => column.index === x.value)) x.value = xOptions.value[0]?.index
  if (!yOptions.value.some(column => column.index === y.value)) y.value = yOptions.value[0]?.index
}, { immediate: true })

const valid = computed(() => x.value !== undefined && y.value !== undefined)
const currentOptions = computed<Option>(() => {
  const xIndex = x.value ?? 0
  const yIndex = y.value ?? 0
  const rows = props.kind === 'line' ? [...props.rows].sort((a, b) => cellLabel(a[xIndex]).localeCompare(cellLabel(b[xIndex]))) : props.rows
  return {
    color: ['#087d71'],
    grid: { top: 25, left: 16, right: 28, bottom: 30, containLabel: true },
    tooltip: { trigger: 'axis', renderMode: 'richText' },
    xAxis: {
      type: 'category', data: rows.map(row => cellLabel(row[xIndex])),
      axisLabel: { width: 85, overflow: 'truncate', color: '#5a6867' },
    },
    yAxis: { type: 'value', name: props.unit || undefined, splitLine: { lineStyle: { color: '#e6ecea' } } },
    series: [{
      name: props.columns[yIndex]?.name,
      type: props.kind,
      data: rows.map(row => {
        const value = row[yIndex]
        if (value === null || value === undefined || value === '') return null
        const number = Number(value)
        return Number.isFinite(number) ? number : null
      }),
      ...(props.kind === 'bar' ? { barMaxWidth: 44 } : { symbolSize: 6 }),
    }],
  } as Option
})

function dispose() {
  observer?.disconnect()
  chart.value?.dispose()
  chart.value = undefined
}

watch(container, element => {
  dispose()
  if (!element) return
  chart.value = init(element, undefined, { renderer: 'canvas' })
  chart.value.setOption(currentOptions.value)
  observer = new ResizeObserver(() => chart.value?.resize())
  observer.observe(element)
}, { flush: 'post' })
watch(currentOptions, option => chart.value?.setOption(option, { notMerge: true }))
onUnmounted(dispose)
</script>

<template>
  <el-empty v-if="!valid" :image-size="68"
    :description="kind === 'line' ? '折线图需要时间字段和数值字段' : '柱状图需要分类字段和数值字段'" />
  <div v-else>
    <div class="chart-controls">
      <label>横轴 <el-select v-model="x" aria-label="图表横轴">
        <el-option v-for="column in xOptions" :key="column.index" :label="column.name" :value="column.index" />
      </el-select></label>
      <label>数值 <el-select v-model="y" aria-label="图表数值">
        <el-option v-for="column in yOptions" :key="column.index" :label="column.name" :value="column.index" />
      </el-select></label>
    </div>
    <div ref="container" class="result-chart" role="img" :aria-label="kind === 'line' ? '查询结果折线图' : '查询结果柱状图'" />
  </div>
</template>
