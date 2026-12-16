export type RecordData = Record<string, any>
export type Field = {
  key: string
  label: string
  kind?: 'text' | 'number' | 'password' | 'textarea' | 'select' | 'list' | 'multi' | 'boolean' | 'records'
  options?: string[] | Array<{ value: string | number; label: string }>
  fields?: Field[]
  hint?: string
  required?: boolean
  show?: (form: RecordData) => boolean
}
type Column = { key: string; label: string; format?: 'date' | 'status' | 'id' | 'count' }

const isJdbc = (form: RecordData) => ['MYSQL', 'POSTGRESQL'].includes(form.kind)
export const schemaFields: Field[] = [
  { key: 'name', label: '仓库字段', required: true },
  { key: 'type', label: 'Spark 类型', required: true, hint: '例如 STRING、BIGINT、TIMESTAMP、DECIMAL(18,2)' },
  { key: 'source', label: '来源字段' },
]
export const qualityFields: Field[] = [
  { key: 'kind', label: '检查类型', kind: 'select', options: ['NOT_NULL', 'UNIQUE', 'ROW_COUNT', 'AGGREGATE'], required: true },
  { key: 'columns', label: '检查字段', kind: 'list', show: form => ['NOT_NULL', 'UNIQUE'].includes(form.kind) },
  { key: 'column', label: '聚合字段', show: form => form.kind === 'AGGREGATE' },
  { key: 'operation', label: '聚合方式', kind: 'select', options: ['SUM', 'MIN', 'MAX', 'AVG'], show: form => form.kind === 'AGGREGATE' },
  { key: 'min', label: '最小值', kind: 'number', show: form => ['ROW_COUNT', 'AGGREGATE'].includes(form.kind) },
  { key: 'max', label: '最大值', kind: 'number', show: form => ['ROW_COUNT', 'AGGREGATE'].includes(form.kind) },
]
export const filterFields: Field[] = [
  { key: 'field', label: '过滤字段', required: true },
  { key: 'operator', label: '运算符', kind: 'select', options: ['EQ', 'NE', 'GT', 'GTE', 'LT', 'LTE', 'IN', 'IS_NULL', 'IS_NOT_NULL'], required: true },
  { key: 'value', label: '条件值', show: form => !['IS_NULL', 'IS_NOT_NULL'].includes(form.operator), hint: 'IN 条件输入 JSON 数组，例如 ["A", "B"]' },
]
export const sourceFields: Field[] = [
  { key: 'name', label: '数据源名称', required: true },
  { key: 'kind', label: '连接类型', kind: 'select', options: ['MYSQL', 'POSTGRESQL', 'CSV', 'PARQUET'], required: true },
  { key: 'host', label: '主机', show: isJdbc, required: true },
  { key: 'port', label: '端口', kind: 'number', show: isJdbc, required: true },
  { key: 'database', label: '数据库', show: isJdbc, required: true },
  { key: 'schema', label: 'Schema', show: isJdbc },
  { key: 'username', label: '只读用户名', show: isJdbc, required: true },
  { key: 'password', label: '密码', kind: 'password', show: isJdbc },
]
export const modelFields: Field[] = [
  { key: 'name', label: '模型名称', required: true },
  { key: 'layer', label: '数仓分层', kind: 'select', options: ['DWD', 'DWS', 'ADS'], required: true },
  { key: 'dependsOn', label: '依赖名称', kind: 'list', hint: '填写上游模型名称或任务的 Spark 输入视图名称，输入后按回车。' },
  { key: 'grain', label: '数据粒度字段', kind: 'list', hint: '填写能标识一行的字段，输入后按回车。' },
  { key: 'sql', label: 'Spark SQL', kind: 'textarea', hint: '通过依赖名称引用上游视图。', required: true },
  { key: 'parameters', label: 'SQL 参数', kind: 'textarea', hint: '输入 JSON 对象，值可以是文本、数值、布尔值或 null。用 :参数名 在 SQL 中引用。' },
  { key: 'expectedSchema', label: '产出字段约定', kind: 'records', fields: schemaFields.slice(0, 2) },
  { key: 'driftPolicy', label: '产出字段变更策略', kind: 'select', options: [{ value: 'FAIL', label: '出现未声明的字段时失败' }, { value: 'ALLOW_ADDITIONS', label: '允许新增字段' }] },
  { key: 'quality', label: '质量规则', kind: 'records', fields: qualityFields },
]
export const jobFields: Field[] = [
  { key: 'name', label: '任务名称', required: true },
  { key: 'sourceId', label: '数据源', kind: 'select', required: true },
  { key: 'inputName', label: 'Spark 输入视图名', required: true },
  { key: 'additionalInputs', label: '附加关联输入（全量快照）', kind: 'records', fields: [
    { key: 'sourceId', label: '关联数据源', kind: 'select', required: true },
    { key: 'inputName', label: '关联输入视图名', required: true },
    { key: 'table', label: '来源表（数据库输入时填写）' },
    { key: 'schema', label: '字段映射', kind: 'records', fields: schemaFields, required: true },
    { key: 'primaryKey', label: '业务主键', kind: 'list' },
  ] },
  { key: 'table', label: '来源表名', hint: '填写表名，必要时使用 schema.table。', required: true, show: form => !['CSV', 'PARQUET'].includes(form.sourceKind) },
  { key: 'mode', label: '同步模式', kind: 'select', options: ['FULL', 'INCREMENTAL'], required: true },
  { key: 'primaryKey', label: '主键字段', kind: 'list', hint: '逐个输入字段并按回车。' },
  { key: 'timestampField', label: '游标时间字段', required: true, show: form => form.mode === 'INCREMENTAL' },
  { key: 'keyField', label: '游标主键字段', required: true, show: form => form.mode === 'INCREMENTAL' },
  { key: 'modelIds', label: '参与运行的 Spark 模型', kind: 'multi', required: true, hint: '按依赖顺序选择模型。' },
  { key: 'dataset', label: '数据集名称', required: true },
  { key: 'publicationStep', label: '产出视图名称', required: true, hint: '填写用于发布的 ADS 模型名称。' },
  { key: 'schedule', label: 'Cron 调度', hint: '使用六段 Spring Cron 表达式。留空时手动运行。' },
  { key: 'csvHeader', label: 'CSV 首行是表头', kind: 'boolean', show: form => form.sourceKind === 'CSV' },
  { key: 'delimiter', label: 'CSV 分隔符', show: form => form.sourceKind === 'CSV' },
  { key: 'driftPolicy', label: '输入字段变更策略', kind: 'select', options: [{ value: 'FAIL', label: '出现未声明的字段时失败' }, { value: 'ALLOW_ADDITIONS', label: '允许新增字段' }] },
  { key: 'schema', label: '输入字段映射', kind: 'records', fields: schemaFields },
]
export const metricFields: Field[] = [
  { key: 'name', label: '指标名称', required: true },
  { key: 'datasetId', label: '数据集', kind: 'select', required: true },
  { key: 'description', label: '业务含义', kind: 'textarea', required: true },
  { key: 'unit', label: '单位' },
  { key: 'synonyms', label: '同义词', kind: 'list' },
  { key: 'dimensions', label: '可用维度', kind: 'list' },
  { key: 'timeField', label: '时间字段', hint: '无时间维度时留空。' },
  { key: 'grain', label: '时间粒度', kind: 'select', options: ['day', 'week', 'month', 'quarter', 'year'], show: form => !!form.timeField },
  { key: 'timezone', label: '业务时区', required: true, hint: '例如 Asia/Shanghai' },
  { key: 'aggregation', label: '聚合方式', kind: 'select', options: ['SUM', 'AVG', 'MIN', 'MAX', 'COUNT', 'COUNT_DISTINCT', 'RATIO'], required: true },
  { key: 'field', label: '聚合字段', required: true },
  { key: 'denominatorField', label: '分母字段', required: true, show: form => form.aggregation === 'RATIO' },
  { key: 'filters', label: '固定过滤条件', kind: 'records', fields: filterFields },
]
export const userFields: Field[] = [
  { key: 'username', label: '用户名', required: true },
  { key: 'password', label: '初始密码', kind: 'password', required: true },
  { key: 'role', label: '角色', kind: 'select', options: [{ value: 'ADMIN', label: '管理员' }, { value: 'USER', label: '业务用户' }], required: true },
]
export const aiFields: Field[] = [
  { key: 'baseUrl', label: '兼容 OpenAI 接口地址', required: true },
  { key: 'model', label: '模型名', required: true },
  { key: 'apiKey', label: 'API Key', kind: 'password', hint: '留空时保留已保存的密钥。' },
  { key: 'timeoutMs', label: '超时（毫秒）', kind: 'number', required: true },
  { key: 'timezone', label: '默认业务时区', required: true },
]

export const resources: Record<string, { title: string; description: string; empty: string; create?: string; fields?: Field[]; defaults?: RecordData; columns: Column[] }> = {
  sources: {
    title: '数据源', description: '连接业务数据库，或将 CSV、Parquet 文件作为任务输入。', empty: '还没有接入数据源',
    create: '新增数据源', fields: sourceFields, defaults: { kind: 'MYSQL', port: 3306, password: '' },
    columns: [{ key: 'name', label: '名称' }, { key: 'kind', label: '类型' }, { key: 'host', label: '主机' }, { key: 'database', label: '数据库' }],
  },
  models: {
    title: 'Spark 模型', description: '维护 Spark SQL、上游依赖、数据粒度与质量规则。', empty: '还没有 Spark 模型',
    create: '新增模型', fields: modelFields, defaults: { layer: 'DWD', dependsOn: [], grain: [], quality: [] },
    columns: [{ key: 'name', label: '名称' }, { key: 'layer', label: '数仓分层' }, { key: 'dependsOn', label: '上游依赖' }, { key: 'revision', label: '当前版本' }],
  },
  jobs: {
    title: '同步任务', description: '配置数据采集、Spark 转换和调度，查看每次运行的日志与质量检查。', empty: '还没有同步任务',
    create: '新建任务', fields: jobFields, defaults: { mode: 'FULL', schema: [], primaryKey: [], modelIds: [], csvHeader: true, delimiter: ',', driftPolicy: 'FAIL' },
    columns: [{ key: 'name', label: '任务名称' }, { key: 'mode', label: '同步模式' }, { key: 'dataset', label: '目标数据集' }, { key: 'schedule', label: 'Cron 调度' }],
  },
  datasets: {
    title: '已发布数据集', description: '查看经质量检查的数据产出、字段与发布版本。', empty: '还没有数据集，请先运行任务', 
    columns: [{ key: 'name', label: '名称' }, { key: 'publishedRevision', label: '已发布版本' }, { key: 'sourceCutoff', label: '来源截止', format: 'date' }, { key: 'publishedAt', label: '发布时间', format: 'date' }],
  },
  metrics: {
    title: '语义指标', description: '维护可复用的业务口径，发布后供问数使用。', empty: '还没有定义指标',
    create: '新建指标', fields: metricFields, defaults: { aggregation: 'SUM', timezone: 'Asia/Shanghai', synonyms: [], dimensions: [], filters: [] },
    columns: [{ key: 'name', label: '指标名称' }, { key: 'aggregation', label: '聚合方式' }, { key: 'grain', label: '时间粒度' }, { key: 'publishedRevision', label: '已发布版本' }],
  },
  users: {
    title: '用户与授权', description: '管理账号状态与已发布数据集访问权限。', empty: '没有账号',
    create: '创建用户', fields: userFields, defaults: { role: 'USER' },
    columns: [{ key: 'username', label: '账号' }, { key: 'role', label: '角色' }, { key: 'enabled', label: '状态' }],
  },
  audit: {
    title: '查询审计', description: '检查问数请求、授权决策、执行状态和耗时。', empty: '还没有审计记录',
    columns: [{ key: 'requestId', label: '请求编号' }, { key: 'accountId', label: '用户编号' }, { key: 'action', label: '操作类型' }, { key: 'status', label: '状态', format: 'status' }, { key: 'durationMs', label: '耗时（毫秒）' }, { key: 'rowCount', label: '行数' }, { key: 'createdAt', label: '发生时间', format: 'date' }],
  },
}

export function cleanPayload(fields: Field[], form: RecordData): RecordData {
  const output: RecordData = {}
  for (const field of fields) {
    if (field.show && !field.show(form)) continue
    const value = form[field.key]
    if (value === undefined || value === null || value === '') continue
    output[field.key] = field.kind === 'records'
      ? (value as RecordData[]).map(record => cleanPayload(field.fields || [], record))
      : typeof value === 'string' && field.kind !== 'password' ? value.trim() : value
  }
  return output
}

export function normalizeFilters(filters: RecordData[]) {
  return filters.map(filter => {
    if (filter.operator !== 'IN' || typeof filter.value !== 'string') return filter
    let value: unknown
    try { value = JSON.parse(filter.value) } catch { throw new Error('IN 条件值必须是一个合法的 JSON 数组。') }
    if (!Array.isArray(value) || value.length === 0) throw new Error('IN 条件值必须是一个非空 JSON 数组。')
    return { ...filter, value }
  })
}
