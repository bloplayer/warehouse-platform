<script setup lang="ts">
import type { Field, RecordData } from '../resources'

const props = defineProps<{ fields: Field[]; form: RecordData }>()
interface Option { value: string | number; label: string }

function options(field: Field): Option[] {
  if (!field.options) return []
  return field.options.map(option => typeof option === 'string' ? { value: option, label: option } : option)
}

function addRecord(field: Field) {
  if (!Array.isArray(props.form[field.key])) props.form[field.key] = []
  props.form[field.key].push({})
}

function selectFileInput(field: Field) {
  if (field.key === 'password' || field.key === 'apiKey') return 'new-password'
  return 'off'
}
</script>

<template>
  <div class="form-grid">
    <template v-for="field in fields" :key="field.key">
      <el-form-item v-if="!field.show || field.show(form)" :label="field.label" :required="field.required"
        :class="{ 'wide-field': ['textarea', 'records'].includes(field.kind || '') }">
        <template v-if="field.kind === 'records'">
          <div class="structured-list">
            <section v-for="(record, index) in (form[field.key] || [])" :key="index" class="structured-record">
              <FormFields :fields="field.fields || []" :form="record" />
              <el-button type="danger" text @click="form[field.key].splice(index, 1)">移除此项</el-button>
            </section>
            <el-button plain @click="addRecord(field)">添加{{ field.label }}</el-button>
          </div>
        </template>
        <el-input-number v-else-if="field.kind === 'number'" v-model="form[field.key]" controls-position="right" :aria-label="field.label" />
        <el-switch v-else-if="field.kind === 'boolean'" v-model="form[field.key]" :aria-label="field.label" />
        <el-select v-else-if="['select', 'list', 'multi'].includes(field.kind || '')"
          v-model="form[field.key]" :aria-label="field.label" :multiple="field.kind !== 'select'"
          :allow-create="field.kind === 'list'" :default-first-option="field.kind === 'list'" filterable clearable
          :placeholder="field.kind === 'list' ? '输入后按回车' : '请选择'">
          <el-option v-for="option in options(field)" :key="option.value" :value="option.value" :label="option.label" />
        </el-select>
        <el-input v-else v-model="form[field.key]" :aria-label="field.label" :required="field.required"
          :type="field.kind === 'password' ? 'password' : field.kind === 'textarea' ? 'textarea' : 'text'"
          :show-password="field.kind === 'password'" :rows="field.kind === 'textarea' ? 5 : undefined"
          :autocomplete="selectFileInput(field)" />
        <small v-if="field.hint" class="field-hint">{{ field.hint }}</small>
      </el-form-item>
    </template>
  </div>
</template>
