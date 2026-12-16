import { ElMessage } from 'element-plus/es/components/message/index'

interface Csrf { headerName: string; token: string }
let csrf: Csrf | null = null

export class ApiError extends Error {
  constructor(readonly status: number, message: string, readonly requestId?: string, readonly code?: string) {
    super(message)
  }
}

export const clearCsrf = () => { csrf = null }

export async function request<T>(path: string, method = 'GET', body?: unknown, signal?: AbortSignal, csrfRetried = false): Promise<T> {
  const headers = new Headers({ Accept: 'application/json' })
  if (!['GET', 'HEAD'].includes(method)) {
    csrf ??= await request<Csrf>('/auth/csrf')
    headers.set(csrf.headerName, csrf.token)
  }
  if (body !== undefined && !(body instanceof FormData)) headers.set('Content-Type', 'application/json')
  const response = await fetch('/api' + path, {
    method, headers, credentials: 'same-origin', signal,
    body: body instanceof FormData ? body : body === undefined ? undefined : JSON.stringify(body),
  })
  if (!response.ok) {
    const error = await response.json().catch(() => ({}))
    if (response.status === 403 && error.code === 'CSRF_INVALID' && !csrfRetried && !signal?.aborted) {
      clearCsrf()
      return request<T>(path, method, body, signal, true)
    }
    if (response.status === 401 && !path.startsWith('/auth/')) window.dispatchEvent(new Event('agent:expired'))
    throw new ApiError(response.status, error.message || localizedErrors[response.status] || '请求失败，请稍后重试。', error.requestId, error.code)
  }
  if (response.status === 204) return undefined as T
  const content = await response.text()
  return (content ? JSON.parse(content) : undefined) as T
}

const localizedErrors: Record<number, string> = {
  400: '提交内容无效，请检查后重试。',
  401: '登录状态已失效，请重新登录。',
  403: '当前账号没有执行此操作的权限。',
  404: '找不到所请求的记录。',
  409: '当前状态下无法完成此操作。',
  413: '文件超过所允许的上传大小。',
}

export function errorText(error: unknown): string {
  if (error instanceof ApiError) return error.requestId ? `${error.message}（请求编号 ${error.requestId}）` : error.message
  if (error instanceof TypeError) return '无法连接服务，请检查后端是否可用。'
  return error instanceof Error ? error.message : '请求失败，请重试。'
}

export function notifyError(error: unknown) { ElMessage.error(errorText(error)) }
export function notifySaved(message = '已保存') { ElMessage.success(message) }

export async function download(path: string, defaultName: string) {
  const response = await fetch('/api' + path, { credentials: 'same-origin' })
  if (!response.ok) {
    const error = await response.json().catch(() => ({}))
    if (response.status === 401) window.dispatchEvent(new Event('agent:expired'))
    throw new ApiError(response.status, error.message || localizedErrors[response.status] || '下载失败。', error.requestId)
  }
  const contentDisposition = response.headers.get('Content-Disposition')
  const encoded = contentDisposition?.match(/filename\*=UTF-8''([^;]+)/i)?.[1]
  const filename = contentDisposition?.match(/filename="?([^";]+)"?/i)?.[1]
  const url = URL.createObjectURL(await response.blob())
  const link = document.createElement('a')
  link.href = url
  link.download = encoded ? decodeURIComponent(encoded) : filename || defaultName
  document.body.append(link)
  link.click()
  link.remove()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}
