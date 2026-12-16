import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { mkdir, readFile } from 'node:fs/promises'
import { resolve, extname, relative, isAbsolute } from 'node:path'
import { fileURLToPath } from 'node:url'
import { once } from 'node:events'
import { chromium } from 'playwright-core'

const executablePath = process.env.BROWSER_EXECUTABLE
if (!executablePath) throw new Error('请设置 BROWSER_EXECUTABLE 为已安装的 Chromium 或 Chrome 路径。')
const browserTemp = fileURLToPath(new URL('../../.tmp/frontend/browser-test/', import.meta.url))
await mkdir(browserTemp, { recursive: true })
Object.assign(process.env, { TEMP: browserTemp, TMP: browserTemp, TMPDIR: browserTemp })
const user = { id: 1, username: 'administrator', role: 'ADMIN', enabled: true }
const dist = fileURLToPath(new URL('../dist/', import.meta.url))
let initialized = false
let loginAttempts = 0
let loggedIn = false
let sent = 0
let cancellations = 0
let revoked = false
const added = []
const sessions = []
const turns = []
const suffix = new Map([['.js', 'application/javascript'], ['.css', 'text/css'], ['.html', 'text/html']])

const server = createServer(async (req, res) => {
  const json = (body, code = 200) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(body)) }
  try {
    if (!req.url.startsWith('/api/')) {
      const file = resolve(dist, '.' + (req.url === '/' ? '/index.html' : req.url))
      const fromDist = relative(dist, file)
      if (isAbsolute(fromDist) || fromDist.startsWith('..')) { res.writeHead(404).end(); return }
      const response = await readFile(file)
      res.writeHead(200, { 'Content-Type': suffix.get(extname(file)) || 'application/octet-stream' }).end(response)
      return
    }
    const path = req.url.slice(4)
    const method = req.method
    const raw = await Array.fromAsync(req)
    const body = raw.length ? JSON.parse(Buffer.concat(raw)) : {}
    if (method !== 'GET' && req.headers['x-test-csrf'] !== 'csrf') { json({ message: 'CSRF missing' }, 403); return }
    if (path === '/auth/csrf') return json({ headerName: 'X-Test-Csrf', token: 'csrf' })
    if (path === '/auth/me') return loggedIn ? json(user) : json({}, 401)
    if (path === '/auth/bootstrap' && method === 'GET') return json({ initialized })
    if (path === '/auth/bootstrap' && method === 'POST') {
      assert.equal(body.token, 'test-init-token')
      initialized = true
      return json({})
    }
    if (path === '/auth/login') {
      loginAttempts++
      if (loginAttempts === 1) return json({ code: 'CSRF_INVALID', message: '会话令牌已失效' }, 403)
      loggedIn = true
      return json(user)
    }
    if (path === '/auth/logout') { loggedIn = false; return json({}) }
    if (!loggedIn) return json({}, 401)
    if (path === '/admin/setup') return json({ sourceConnected: false, metadataSynced: false, published: false, modelConfigured: false, firstGrant: false })
    if (path === '/admin/model' && method === 'GET') return json({ model: 'remote-model', baseUrl: 'https://model.invalid', timeoutMs: 8000, timezone: 'Asia/Shanghai', hasApiKey: true })
    if (path === '/admin/model/test') { assert.equal(body.model, 'remote-model'); return json({ status: 'SUCCESS', message: '模型连接和 JSON 应答正常。' }) }
    if (path === '/admin/sources' && method === 'GET') return json(added)
    if (path === '/admin/sources' && method === 'POST') {
      assert.equal(body.kind, 'MYSQL')
      assert.equal(body.port, 3306)
      const source = { ...body, id: added.length + 1 }
      delete source.password
      added.push(source)
      return json(source)
    }
    if (path === '/admin/sources/1/tables') return json({ tables: [{ name: 'telemetry' }] })
    if (path === '/admin/sources/1/tables?table=telemetry') return json({ columns: [{ name: 'signal', type: 'DECIMAL' }], rows: [[77]] })
    if (path === '/admin/sources/1/test') return json({ success: true })
    if (path === '/sessions' && method === 'GET') return json(sessions)
    if (path === '/sessions' && method === 'POST') {
      const session = { id: 1, title: body.title }
      sessions.push(session)
      return json(session)
    }
    if (path === '/sessions/1/turns' && method === 'GET') return json(turns)
    if (path === '/sessions/1/turns' && method === 'POST') {
      assert.ok(body.submissionKey)
      const turn = { id: ++sent, request_id: 'request-test', status: 'RUNNING', question: body.question }
      turns.push(turn)
      return json(turn)
    }
    if (path === '/turns/1') {
      if (revoked) return json({ ...turns[0], status: 'DENIED', result: null, answer: '当前没有访问权限' })
      const done = { ...turns[0], status: 'SUCCESS', answer: '共有两条分组结果。', result: {
        columns: [{ name: '日期', type: 'DATE' }, { name: '计数', type: 'BIGINT' }],
        rows: [['2026-11-01', 12], ['2026-11-02', 19]],
        row_count: 2, truncated: true, sql: 'SELECT date_key, count FROM allowed_view',
        metric_notes: ['按日期统计'], time_range: '2026 年 11 月', dataset_name: '遥测数据',
      } }
      turns[0] = done
      return json(done)
    }
    if (path === '/turns/2') return json(turns[1])
    if (path === '/turns/2/cancel') {
      cancellations++
      turns[1].status = 'CANCELLED'
      return json(turns[1])
    }
    if (path === '/turns/1/csv') {
      res.writeHead(200, { 'Content-Type': 'text/csv;charset=utf-8', 'Content-Disposition': 'attachment; filename="export.csv"' })
      res.end('date,count\n2026-11-01,12\n')
      return
    }
    json({ message: 'Unknown mock endpoint ' + req.url }, 404)
  } catch (error) { console.log(req.url, error.message); json({ message: error.message }, 500) }
})
server.listen(0, '127.0.0.1')
await once(server, 'listening')
const port = server.address().port
const browser = await chromium.launch({
  executablePath,
  downloadsPath: resolve(browserTemp, 'downloads'),
  args: ['--disable-crash-reporter', '--disable-breakpad', '--no-first-run'],
})
try {
  const page = await browser.newPage({ viewport: { width: 1280, height: 850 } })
  const errors = []
  page.on('pageerror', error => errors.push(error.message))
  page.setDefaultTimeout(6500)
  await page.goto('http://127.0.0.1:' + port)
  await page.getByRole('heading', { name: '初始化管理员' }).waitFor()
  await page.locator('[name=username]').fill('administrator')
  await page.locator('[name=password]').fill('Longer-local-password-001')
  await page.locator('[name=bootstrapToken]').fill('test-init-token')
  await page.getByRole('button', { name: '创建并登录' }).click()
  await page.getByRole('heading', { name: '部署进度' }).waitFor()
  assert.equal(loginAttempts, 2)
  await page.getByRole('link', { name: '数据源', exact: true }).click()
  await page.getByRole('button', { name: '新增数据源' }).click()
  await page.getByRole('textbox', { name: '数据源名称' }).fill('遥测数据库')
  await page.getByRole('textbox', { name: '主机' }).fill('mysql')
  await page.getByRole('textbox', { name: '数据库', exact: true }).fill('telemetry')
  await page.getByRole('textbox', { name: '只读用户名' }).fill('read_only')
  await page.getByRole('textbox', { name: '密码' }).fill('secret')
  await page.getByRole('button', { name: '保存', exact: true }).click()
  await page.getByText('遥测数据库', { exact: true }).waitFor()
  await page.getByRole('button', { name: '测试', exact: true }).click()
  await page.getByText('数据源连接通过').waitFor()
  await page.getByRole('button', { name: '表与预览', exact: true }).click()
  await page.getByRole('combobox', { name: '来源表' }).click()
  await page.getByRole('option', { name: 'telemetry', exact: true }).click()
  await page.getByRole('button', { name: '查看字段和样例' }).click()
  await page.getByRole('columnheader', { name: 'signal', exact: true }).waitFor()
  await page.getByRole('cell', { name: '77', exact: true }).waitFor()
  await page.keyboard.press('Escape')
  await page.getByRole('link', { name: '推理模型', exact: true }).click()
  await page.getByRole('button', { name: '测试连接' }).click()
  await page.getByText('模型连接和 JSON 应答正常。').waitFor()
  await page.getByRole('link', { name: '数据问答', exact: true }).click()
  await page.getByRole('textbox', { name: '输入业务问题' }).fill('按天查看遥测数量')
  await page.getByRole('button', { name: '发送', exact: true }).click()
  await page.getByText('共有两条分组结果。').waitFor()
  await page.getByText('结果已截断。', { exact: false }).waitFor()
  await page.getByText('SQL 与统计口径').click()
  await page.getByText('SELECT date_key, count FROM allowed_view').waitFor()
  await page.getByText('折线图', { exact: true }).click()
  await page.locator('.result-chart canvas').waitFor()
  const download = page.waitForEvent('download')
  await page.getByRole('button', { name: 'CSV', exact: true }).click()
  assert.equal((await download).suggestedFilename(), 'export.csv')
  await page.getByRole('textbox', { name: '输入业务问题' }).fill('换成上一天')
  await page.getByRole('button', { name: '发送', exact: true }).click()
  await page.getByRole('button', { name: '取消执行' }).click()
  await page.getByText('已取消', { exact: true }).waitFor()
  assert.equal(cancellations, 1)
  await page.getByRole('button', { name: '新建会话' }).click()
  await page.getByRole('heading', { name: '用中文询问业务数据' }).waitFor()
  await page.getByRole('button', { name: /按天查看遥测数量/ }).click()
  await page.getByText('共有两条分组结果。').waitFor()
  revoked = true
  await page.getByRole('button', { name: '柱状图', exact: true }).click()
  await page.getByText('当前没有访问权限').waitFor()
  assert.equal(await page.locator('.query-result').count(), 0)
  await page.getByRole('button', { name: '退出登录' }).click()
  await page.getByRole('heading', { name: '登录工作空间' }).waitFor()
  assert.deepEqual(errors, [])
  console.log('Frontend browser smoke passed: bootstrap, admin source/test/preview, model test, conversations, chart, CSV, cancellation, history, permission recheck, logout')
} finally {
  await browser.close()
  server.close()
}
