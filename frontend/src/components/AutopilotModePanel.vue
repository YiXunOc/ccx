<template>
  <div class="autopilot-mode-panel">
    <v-card variant="outlined" rounded="lg">
      <v-card-title class="d-flex align-center text-subtitle-1 font-weight-bold pb-0">
        <v-icon size="20" class="mr-2" color="primary">mdi-steering</v-icon>
        {{ t('autopilot.modePanel.title') }}
      </v-card-title>

      <v-card-text>
        <!-- KillSwitch 警告 -->
        <v-alert
          v-if="localConfig.killSwitchActive"
          type="error"
          variant="tonal"
          density="compact"
          class="mb-4"
          icon="mdi-alert-octagon"
        >
          {{ t('autopilot.modePanel.killSwitchActive') }}
        </v-alert>
        <v-alert
          v-if="localConfig.killSwitchForced"
          type="warning"
          variant="tonal"
          density="compact"
          class="mb-4"
          icon="mdi-alert"
        >
          {{ t('autopilot.modePanel.killSwitchForced') }}
        </v-alert>

        <!-- KillSwitch 开关 -->
        <div class="mb-4">
          <v-switch
            :model-value="localConfig.killSwitchActive"
            :label="t('autopilot.modePanel.killSwitch')"
            color="error"
            density="compact"
            hide-details
            :disabled="saving || localConfig.killSwitchForced === true"
            @update:model-value="updateKillSwitch"
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ t('autopilot.modePanel.killSwitchHint') }}
          </div>
        </div>

        <!-- 场景模式选择 -->
        <div class="mb-4">
          <div class="text-caption text-medium-emphasis mb-2">
            {{ t('autopilot.modePanel.scenario') }}
          </div>
          <v-select
            v-model="localConfig.scenario"
            :items="scenarioItems"
            item-title="label"
            item-value="value"
            variant="outlined"
            density="compact"
            hide-details
            :disabled="localConfig.killSwitchActive"
            style="max-width: 300px;"
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ t(`autopilot.scenarioDesc.${localConfig.scenario ?? 'auto'}`) }}
          </div>
          <!-- 非 auto 场景显示预设参数摘要 -->
          <div
            v-if="localConfig.scenario && localConfig.scenario !== 'auto'"
            class="text-caption text-medium-emphasis mt-2 scenario-summary"
          >
            <v-icon size="14" class="mr-1">mdi-tune-variant</v-icon>
            {{ scenarioSummary }}
          </div>
          <div v-else class="text-caption text-medium-emphasis mt-2">
            {{ t('autopilot.modePanel.scenarioHeaderHint') }}
          </div>
        </div>

        <div class="mb-4">
          <v-switch
            v-model="localConfig.manualOrderEnabled"
            :label="t('autopilot.modePanel.manualOrder')"
            :disabled="localConfig.killSwitchActive"
            color="primary"
            density="compact"
            hide-details
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ t('autopilot.modePanel.manualOrderHint') }}
          </div>
        </div>

        <!-- 价格偏好选择 -->
        <div class="mb-4">
          <div class="text-caption text-medium-emphasis mb-2">
            {{ t('autopilot.modePanel.costPreference') }}
          </div>
          <v-select
            v-model="localConfig.costPreference"
            :items="costPreferenceItems"
            item-title="label"
            item-value="value"
            variant="outlined"
            density="compact"
            hide-details
            :disabled="localConfig.killSwitchActive || scenarioActive"
            style="max-width: 300px;"
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ scenarioActive
              ? t('autopilot.modePanel.costPreferenceFollowsScenario')
              : t(`${localConfig.manualOrderEnabled ? 'autopilot.manualOrderDesc' : 'autopilot.costPreferenceDesc'}.${localConfig.costPreference}`) }}
          </div>
        </div>

        <!-- 竞速模式（随整卡保存提交） -->
        <div class="mb-4">
          <v-switch
            v-model="localConfig.racingEnabled"
            :label="t('autopilot.modePanel.racing')"
            color="primary"
            density="compact"
            hide-details
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ t('autopilot.modePanel.racingHint') }}
          </div>
          <v-switch
            v-model="localConfig.rateLimitDiscoveryEnabled"
            :label="t('autopilot.modePanel.rateLimitDiscovery')"
            color="primary"
            density="compact"
            hide-details
            class="mt-3"
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ t('autopilot.modePanel.rateLimitDiscoveryHint') }}
          </div>
          <v-switch
            v-model="localConfig.keyAutoWeightEnabled"
            :label="t('autopilot.modePanel.keyAutoWeight')"
            color="primary"
            density="compact"
            hide-details
            class="mt-3"
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ t('autopilot.modePanel.keyAutoWeightHint') }}
          </div>
          <v-switch
            v-model="localConfig.affinityPriorityEnabled"
            :label="t('autopilot.modePanel.affinityPriority')"
            color="primary"
            density="compact"
            hide-details
            class="mt-3"
          />
          <div class="text-caption text-medium-emphasis mt-1">
            {{ t('autopilot.modePanel.affinityPriorityHint') }}
          </div>
          <v-switch
            data-testid="request-log-switch"
            :model-value="requestLogsActive"
            :label="t('autopilot.modePanel.requestLogsEnable')"
            :aria-describedby="requestLogsHintId"
            :disabled="saving"
            color="primary"
            density="compact"
            hide-details
            class="mt-3"
            @update:model-value="updateRequestLogs"
            @input="restoreRequestLogsChecked"
          />
          <div :id="requestLogsHintId" class="text-caption text-medium-emphasis mt-1">
            {{ t('autopilot.modePanel.requestLogsHint') }}
          </div>
          <div v-if="requestLogsActive" data-testid="request-log-status" role="status" class="text-caption mt-1">
            {{ t('autopilot.modePanel.requestLogsActive') }}
          </div>
          <div v-else-if="config.requestLogCollectionEnabled" class="d-flex align-center flex-wrap ga-2 mt-1">
            <div role="status" class="text-caption text-warning">
              {{ t('autopilot.modePanel.requestLogsUnavailable') }}
            </div>
            <v-btn
              data-testid="request-log-disable"
              size="small"
              variant="text"
              :disabled="saving"
              @click="emit('set-request-logs', false)"
            >
              {{ t('autopilot.modePanel.requestLogsDisable') }}
            </v-btn>
          </div>
          <v-dialog v-if="confirmRequestLogs" v-model="confirmRequestLogs" max-width="520">
            <v-card>
              <v-card-title>{{ t('autopilot.modePanel.requestLogsEnable') }}</v-card-title>
              <v-card-text>
                <p>{{ t('autopilot.modePanel.requestLogsConfirm') }}</p>
                <div class="d-flex justify-end ga-2 mt-4">
                  <v-btn data-testid="request-log-cancel" variant="text" @click="confirmRequestLogs = false">
                    {{ t('autopilot.modePanel.requestLogsCancel') }}
                  </v-btn>
                  <v-btn data-testid="request-log-confirm" color="warning" :disabled="saving" @click="enableRequestLogs">
                    {{ t('autopilot.modePanel.requestLogsEnable') }}
                  </v-btn>
                </div>
              </v-card-text>
            </v-card>
          </v-dialog>
        </div>

        <!-- 保存按钮 -->
        <div class="d-flex ga-2">
          <v-btn
            color="primary"
            variant="flat"
            :loading="saving"
            :disabled="!hasChanges"
            @click="saveConfig"
          >
            {{ t('autopilot.modePanel.save') }}
          </v-btn>
          <v-btn
            variant="text"
            :disabled="!hasChanges"
            @click="resetConfig"
          >
            {{ t('autopilot.modePanel.reset') }}
          </v-btn>
        </div>
      </v-card-text>
    </v-card>
  </div>
</template>

<script setup lang="ts">
import { computed, reactive, ref, useId, watch } from 'vue'
import { useI18n } from '@/i18n'
import type { RoutingScenario, ScenarioPresetView, SmartRoutingConfig } from '@/services/api-types'

const props = defineProps<{
  config: SmartRoutingConfig
  saving: boolean
}>()

const emit = defineEmits<{
  'update:config': [config: SmartRoutingConfig]
  'set-request-logs': [enabled: boolean]
}>()

const { t } = useI18n()
const confirmRequestLogs = ref(false)
const requestLogsActive = computed(() => props.config.requestLogCollectionActive === true)
const requestLogsHintId = useId()

function updateRequestLogs(enabled: boolean | null) {
  if (props.saving || typeof enabled !== 'boolean' || enabled === requestLogsActive.value) return
  if (enabled) confirmRequestLogs.value = true
  else emit('set-request-logs', false)
}

function restoreRequestLogsChecked(event: Event) {
  // The native checkbox changes before Vuetify emits; keep it aligned until the backend responds.
  if (event.target instanceof HTMLInputElement) event.target.checked = requestLogsActive.value
}

function enableRequestLogs() {
  if (props.saving || props.config.requestLogCollectionActive) return
  confirmRequestLogs.value = false
  emit('set-request-logs', true)
}

// 本地可编辑副本（深拷贝，避免直接修改 props）
const localConfig = reactive<SmartRoutingConfig>(cloneConfig(props.config))

// 监听 props 变化（保存后父组件传入新配置时同步）
watch(() => props.config, (newCfg) => {
  localConfig.killSwitchActive = newCfg.killSwitchActive
  localConfig.killSwitchConfigured = newCfg.killSwitchConfigured
  localConfig.killSwitchForced = newCfg.killSwitchForced
  localConfig.costPreference = newCfg.costPreference
  localConfig.manualOrderEnabled = newCfg.manualOrderEnabled ?? false
  localConfig.scenario = newCfg.scenario ?? 'auto'
  localConfig.scenarioPresets = newCfg.scenarioPresets
  localConfig.l2ProbeEnabled = newCfg.l2ProbeEnabled
  localConfig.racingEnabled = newCfg.racingEnabled ?? false
  localConfig.affinityPriorityEnabled = newCfg.affinityPriorityEnabled ?? false
  localConfig.rateLimitDiscoveryEnabled = newCfg.rateLimitDiscoveryEnabled
  localConfig.keyAutoWeightEnabled = newCfg.keyAutoWeightEnabled ?? true
})

// 场景模式选项
const scenarioItems = computed(() => ([
  { value: 'auto', label: t('autopilot.scenario.auto') },
  { value: 'daily_dev', label: t('autopilot.scenario.daily_dev') },
  { value: 'hard_problem', label: t('autopilot.scenario.hard_problem') },
  { value: 'background', label: t('autopilot.scenario.background') },
  { value: 'batch_cheap', label: t('autopilot.scenario.batch_cheap') },
] as { value: RoutingScenario; label: string }[]))

// 价格偏好选项
const costPreferenceItems = computed(() => [
  { value: 'quality_first', label: t('autopilot.costPreference.quality_first') },
  { value: 'balanced', label: t('autopilot.costPreference.balanced') },
  { value: 'cost_first', label: t('autopilot.costPreference.cost_first') },
])

// 当前是否命中具体场景（非 auto）
const scenarioActive = computed(() => {
  const s = localConfig.scenario ?? 'auto'
  return s !== 'auto'
})

// 当前命中场景的预设参数（来自后端 scenarioPresets）
const activePreset = computed<ScenarioPresetView | undefined>(() => {
  const key = localConfig.scenario
  if (!key || key === 'auto') return undefined
  return (localConfig.scenarioPresets ?? []).find(p => p.key === key)
})

// 场景参数摘要：质量下限 · 价格偏好 · effort 区间
const scenarioSummary = computed(() => {
  const preset = activePreset.value
  if (!preset) return ''
  const parts: string[] = [
    t(`autopilot.qualityTier.${preset.minQualityTier}`),
    t(`autopilot.costPreference.${preset.costPreference}`),
  ]
  if (preset.effortFloor || preset.effortCeil) {
    const floor = preset.effortFloor ?? 'low'
    const ceil = preset.effortCeil ?? 'ultra'
    parts.push(t('autopilot.effortRange', { floor, ceil }))
  }
  return parts.join(' · ')
})

// 急停属于安全控制：切换时立即提交，并由后端响应确认后再更新显示。
function updateKillSwitch(enabled: boolean | null) {
  if (typeof enabled !== 'boolean' || props.saving || localConfig.killSwitchForced === true) return
  emit('update:config', {
    ...cloneConfig(localConfig),
    killSwitchActive: enabled,
  })
}

// 检测需要手动保存的普通配置变更
const hasChanges = computed(() => {
  return localConfig.costPreference !== props.config.costPreference
    || (localConfig.manualOrderEnabled ?? false) !== (props.config.manualOrderEnabled ?? false)
    || (localConfig.scenario ?? 'auto') !== (props.config.scenario ?? 'auto')
    || (localConfig.racingEnabled ?? false) !== (props.config.racingEnabled ?? false)
    || (localConfig.affinityPriorityEnabled ?? false) !== (props.config.affinityPriorityEnabled ?? false)
    || localConfig.rateLimitDiscoveryEnabled !== props.config.rateLimitDiscoveryEnabled
    || (localConfig.keyAutoWeightEnabled ?? true) !== (props.config.keyAutoWeightEnabled ?? true)
})

// 保存普通配置
function saveConfig() {
  emit('update:config', cloneConfig(localConfig))
}

// 重置为父组件传入的值
function resetConfig() {
  localConfig.killSwitchActive = props.config.killSwitchActive
  localConfig.killSwitchConfigured = props.config.killSwitchConfigured
  localConfig.killSwitchForced = props.config.killSwitchForced
  localConfig.costPreference = props.config.costPreference
  localConfig.manualOrderEnabled = props.config.manualOrderEnabled ?? false
  localConfig.scenario = props.config.scenario ?? 'auto'
  localConfig.racingEnabled = props.config.racingEnabled ?? false
  localConfig.affinityPriorityEnabled = props.config.affinityPriorityEnabled ?? false
  localConfig.rateLimitDiscoveryEnabled = props.config.rateLimitDiscoveryEnabled
  localConfig.keyAutoWeightEnabled = props.config.keyAutoWeightEnabled ?? true
}

// 深拷贝配置（只拷贝前端需要的字段）
function cloneConfig(src: SmartRoutingConfig): SmartRoutingConfig {
  return {
    killSwitchActive: src.killSwitchActive,
    killSwitchConfigured: src.killSwitchConfigured,
    killSwitchForced: src.killSwitchForced,
    costPreference: src.costPreference,
    manualOrderEnabled: src.manualOrderEnabled ?? false,
    scenario: src.scenario ?? 'auto',
    scenarioPresets: src.scenarioPresets ? [...src.scenarioPresets] : undefined,
    l2ProbeEnabled: src.l2ProbeEnabled,
    racingEnabled: src.racingEnabled,
    affinityPriorityEnabled: src.affinityPriorityEnabled ?? false,
    rateLimitDiscoveryEnabled: src.rateLimitDiscoveryEnabled,
    keyAutoWeightEnabled: src.keyAutoWeightEnabled ?? true,
  }
}
</script>

<style scoped>
.scenario-summary {
  display: inline-flex;
  align-items: center;
  line-height: 1.4;
}
</style>
