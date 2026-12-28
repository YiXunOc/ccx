<template>
  <div class="autopilot-view">
    <!-- 标题栏 -->
    <div class="d-flex align-center justify-space-between mb-4">
      <div class="d-flex align-center">
        <v-icon size="28" class="mr-2" color="primary">mdi-steering</v-icon>
        <span class="text-h5 font-weight-bold">{{ t('autopilot.title') }}</span>
      </div>
      <v-btn
        variant="tonal"
        prepend-icon="mdi-refresh"
        :loading="loading"
        @click="fetchAll"
      >
        {{ t('app.actions.refresh') }}
      </v-btn>
    </div>

    <!-- 加载态 -->
    <div v-if="loading && !config" class="text-center py-12">
      <v-progress-circular indeterminate color="primary" size="48" />
    </div>

    <!-- 内容 -->
    <template v-else-if="config">
      <!-- 全局策略面板 -->
      <AutopilotModePanel
        :config="config"
        :saving="saving"
        @update:config="handleConfigUpdate"
        @set-request-logs="setRequestLogs"
      />

      <v-alert v-if="requestLogCollectionError" class="mt-3" type="error" role="alert">
        {{ requestLogCollectionError }}
      </v-alert>

      <AutopilotPriceTable
        ref="priceTable"
        class="mt-6"
        :active="config.killSwitchActive === false && config.manualOrderEnabled === true"
      />

      <!-- 路由诊断（dry-run，不发送真实上游请求） -->
      <AutopilotDiagnosePanel class="mt-6" />

      <!-- Trace 统计 -->
      <AutopilotTraceStats
        v-if="traceStats"
        :stats="traceStats"
        class="mt-6"
      />

      <!-- Trace 列表 -->
      <AutopilotTraceTable
        :traces="traces"
        :loading="tracesLoading"
        :partial="tracesPartial"
        class="mt-4"
        @refresh="fetchTraces"
        @select="openTraceDetail"
      />
    </template>

    <!-- 空态 -->
    <EmptyState
      v-else
      icon="mdi-steering"
      :title="t('autopilot.empty.title')"
      :description="t('autopilot.empty.description')"
      :action-label="t('app.actions.refresh')"
      @action="fetchAll"
    />

    <!-- Trace 详情对话框 -->
    <AutopilotTraceDetailDialog
      v-model="detailDialogOpen"
      :trace-uid="selectedTraceUid"
    />
  </div>
</template>

<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { useI18n } from '@/i18n'
import { api } from '@/services/api'
import AutopilotModePanel from '@/components/AutopilotModePanel.vue'
import AutopilotPriceTable from '@/components/AutopilotPriceTable.vue'
import AutopilotDiagnosePanel from '@/components/AutopilotDiagnosePanel.vue'
import AutopilotTraceStats from '@/components/AutopilotTraceStats.vue'
import AutopilotTraceTable from '@/components/AutopilotTraceTable.vue'
import AutopilotTraceDetailDialog from '@/components/AutopilotTraceDetailDialog.vue'
import EmptyState from '@/components/EmptyState.vue'
import type {
  SmartRoutingConfig,
  SmartRoutingConfigUpdate,
  AutopilotTraceStats as TraceStatsType,
  TraceSummary,
} from '@/services/api-types'

const { t } = useI18n()

const config = ref<SmartRoutingConfig | null>(null)
const priceTable = ref<InstanceType<typeof AutopilotPriceTable> | null>(null)
const traceStats = ref<TraceStatsType | null>(null)
const traces = ref<TraceSummary[]>([])
const tracesPartial = ref(false)
const loading = ref(true)
const saving = ref(false)
const requestLogCollectionError = ref('')
const tracesLoading = ref(false)

// 详情对话框状态
const detailDialogOpen = ref(false)
const selectedTraceUid = ref('')

async function fetchAll() {
  loading.value = true
  const prices = priceTable.value?.refresh()
  try {
    const updated = await api.getSmartRoutingConfig()
    // Replacing identical config would reset the mode panel's independent draft.
    if (JSON.stringify(config.value) !== JSON.stringify(updated)) config.value = updated
    const [stats, traceResp] = await Promise.allSettled([
      api.getAutopilotTraceStats(),
      api.getAutopilotTraces({ limit: 50 }),
    ])
    if (stats.status === 'fulfilled') traceStats.value = stats.value
    if (traceResp.status === 'fulfilled') {
      traces.value = traceResp.value.traces
      tracesPartial.value = traceResp.value.partial ?? false
    }
  } catch (e) {
    console.error('[Autopilot-View] 加载失败:', e)
  } finally {
    await prices
    loading.value = false
  }
}

async function fetchTraces() {
  tracesLoading.value = true
  try {
    const resp = await api.getAutopilotTraces({ limit: 50 })
    traces.value = resp.traces
    tracesPartial.value = resp.partial ?? false
  } catch (e) {
    console.error('[Autopilot-View] Trace 刷新失败:', e)
  } finally {
    tracesLoading.value = false
  }
}

function openTraceDetail(traceUid: string) {
  selectedTraceUid.value = traceUid
  detailDialogOpen.value = true
}

async function handleConfigUpdate(updated: SmartRoutingConfig) {
  const current = config.value
  if (!current) return

  saving.value = true
  try {
    const payload: SmartRoutingConfigUpdate = {}
    if (updated.costPreference !== current.costPreference) {
      payload.costPreference = updated.costPreference
    }
    if ((updated.manualOrderEnabled ?? false) !== (current.manualOrderEnabled ?? false)) {
      payload.manualOrderEnabled = updated.manualOrderEnabled ?? false
    }
    if ((updated.scenario ?? 'auto') !== (current.scenario ?? 'auto')) {
      payload.scenario = updated.scenario ?? 'auto'
    }
    if ((updated.racingEnabled ?? false) !== (current.racingEnabled ?? false)) {
      payload.racingEnabled = updated.racingEnabled ?? false
    }
    if ((updated.affinityPriorityEnabled ?? false) !== (current.affinityPriorityEnabled ?? false)) {
      payload.affinityPriorityEnabled = updated.affinityPriorityEnabled ?? false
    }
    if (updated.rateLimitDiscoveryEnabled !== current.rateLimitDiscoveryEnabled) {
      payload.rateLimitDiscoveryEnabled = updated.rateLimitDiscoveryEnabled
    }
    if ((updated.keyAutoWeightEnabled ?? true) !== (current.keyAutoWeightEnabled ?? true)) {
      payload.keyAutoWeightEnabled = updated.keyAutoWeightEnabled ?? true
    }
    if (
      current.killSwitchForced === false
      && typeof current.killSwitchConfigured === 'boolean'
      && updated.killSwitchActive !== current.killSwitchConfigured
    ) {
      payload.killSwitch = updated.killSwitchActive
    }
    const resp = await api.updateSmartRoutingConfig(payload)
    config.value = resp
  } catch (e) {
    console.error('[Autopilot-View] 配置保存失败:', e)
  } finally {
    saving.value = false
  }
}

async function setRequestLogs(enabled: boolean) {
  if (saving.value) return
  saving.value = true
  requestLogCollectionError.value = ''
  try {
    const updated = await api.updateSmartRoutingConfig({ requestLogCollectionEnabled: enabled })
    // Update logging status without replacing the rest of the editor's inputs.
    if (config.value) {
      config.value.requestLogCollectionEnabled = updated.requestLogCollectionEnabled
      config.value.requestLogCollectionActive = updated.requestLogCollectionActive
    }
  } catch (e) {
    requestLogCollectionError.value = e instanceof Error ? e.message : t('autopilot.modePanel.requestLogsError')
  } finally {
    saving.value = false
  }
}

onMounted(fetchAll)
</script>
