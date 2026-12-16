<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { ArrowRight, DataAnalysis } from '@element-plus/icons-vue'
import { clearCsrf, errorText, request } from '../api'

interface Account { id: number; username: string; role: string }
const emit = defineEmits<{ login: [account: Account] }>()
const form = reactive({ username: '', password: '', token: '' })
const initialized = ref<boolean | null>(null)
const busy = ref(false)
const error = ref('')

async function check() {
  busy.value = true
  error.value = ''
  try { initialized.value = (await request<{ initialized: boolean }>('/auth/bootstrap')).initialized }
  catch (cause) { error.value = errorText(cause) }
  finally { busy.value = false }
}

async function submit() {
  busy.value = true
  error.value = ''
  try {
    if (initialized.value === false) {
      await request('/auth/bootstrap', 'POST', { ...form })
      initialized.value = true
      form.token = ''
      clearCsrf()
    }
    const account = await request<Account>('/auth/login', 'POST', { username: form.username, password: form.password })
    clearCsrf()
    emit('login', account)
  } catch (cause) { error.value = errorText(cause) }
  finally { busy.value = false }
}

onMounted(check)
</script>

<template>
  <main class="login-grid">
    <section class="login-brand-panel">
      <a class="brand" href="/">
        <span class="brand-mark"><DataAnalysis /></span><span><strong>Data Agent</strong><small>数据仓库</small></span>
      </a>
      <div class="login-pitch">
        <h1>从数据仓库<br>找到业务答案</h1>
        <p>接入数据源、发布可追溯的数据集，使用团队确认的指标口径进行问答。</p>
      </div>
      <div class="warehouse-grid" aria-hidden="true"><i /><i /><i /><i /><i /><i /><i /><i /><i /></div>
    </section>
    <section class="login-form-panel">
      <div v-loading="busy && initialized === null" class="login-card">
        <h2>{{ initialized === false ? '初始化管理员' : '登录工作空间' }}</h2>
        <p v-if="initialized === false">使用部署配置中的初始化令牌创建首位管理员。</p>
        <el-alert v-if="error" type="error" :title="error" :closable="false" show-icon />
        <el-button v-if="initialized === null && !busy" class="login-submit" @click="check">重新连接</el-button>
        <el-form v-else-if="initialized !== null" label-position="top" @submit.prevent="submit">
          <el-form-item label="用户名"><el-input v-model="form.username" name="username" autocomplete="username" required /></el-form-item>
          <el-form-item label="密码"><el-input v-model="form.password" name="password" type="password"
            :autocomplete="initialized ? 'current-password' : 'new-password'" show-password required /></el-form-item>
          <el-form-item v-if="initialized === false" label="初始化令牌">
            <el-input v-model="form.token" name="bootstrapToken" type="password" autocomplete="off" show-password required />
          </el-form-item>
          <el-button class="login-submit" native-type="submit" type="primary" :loading="busy" :icon="ArrowRight">
            {{ initialized === false ? '创建并登录' : '登录' }}
          </el-button>
        </el-form>
      </div>
    </section>
  </main>
</template>
