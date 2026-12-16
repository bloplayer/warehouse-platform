export function dateLabel(value?: string | null): string {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.getTime()) ? value : new Intl.DateTimeFormat('zh-CN', {
    year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
  }).format(date)
}

export function cellLabel(value: unknown): string {
  if (value === null || value === undefined) return '—'
  return typeof value === 'object' ? JSON.stringify(value) : String(value)
}

export const statusLabels: Record<string, string> = {
  QUEUED: '排队中', PENDING: '等待中', RUNNING: '执行中', SUCCESS: '成功', OK: '正常',
  SUCCEEDED: '成功', FAILED: '失败', NO_DATA: '无数据', CLARIFY: '需要澄清',
  NO_PUBLISHED: '没有可查询的已发布数据',
  MODEL_ERROR: '模型失败', QUERY_ERROR: '查询失败', TIMEOUT: '查询超时', DENIED: '权限不足',
  CANCELLED: '已取消', CANCELED: '已取消', PUBLISHED: '已发布', DRAFT: '草稿',
  PASS: '通过', WARN: '警告', FAIL: '未通过', NEVER: '尚未执行', READY: '就绪',
}

export function statusLabel(status?: string) { return statusLabels[status || ''] || status || '—' }

export function statusColor(status?: string): 'info' | 'primary' | 'success' | 'danger' | 'warning' {
  if (['SUCCESS', 'SUCCEEDED', 'PUBLISHED', 'PASS', 'READY'].includes(status || '')) return 'success'
  if (['FAILED', 'FAIL', 'MODEL_ERROR', 'QUERY_ERROR', 'TIMEOUT', 'DENIED'].includes(status || '')) return 'danger'
  if (['RUNNING', 'QUEUED', 'PENDING'].includes(status || '')) return 'primary'
  if (['CLARIFY', 'WARN', 'NO_DATA', 'NO_PUBLISHED'].includes(status || '')) return 'warning'
  return 'info'
}

export const isRunning = (status?: string) => ['RUNNING', 'QUEUED', 'PENDING'].includes(status || '')
