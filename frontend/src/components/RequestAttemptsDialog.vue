<template>
  <v-dialog :model-value="modelValue" max-width="760" @update:model-value="$emit('update:modelValue', $event)">
    <v-card>
      <v-card-title class="d-flex align-center justify-space-between">
        <span>{{ t('channelLogs.requestChainTitle') }}</span>
        <div>
          <v-btn icon="mdi-refresh" variant="text" size="small" :disabled="loading" :aria-label="t('channelLogs.requestChainRefresh')" @click="$emit('refresh')" />
          <v-btn icon="mdi-close" variant="text" size="small" :aria-label="t('channelLogs.requestChainClose')" @click="$emit('update:modelValue', false)" />
        </div>
      </v-card-title>
      <v-divider />
      <v-card-text>
        <v-progress-linear v-if="loading" indeterminate color="primary" />
        <v-alert v-else-if="error" type="error" variant="tonal">{{ t('channelLogs.requestChainError') }}</v-alert>
        <div v-else-if="!data?.attempts.length" class="text-medium-emphasis py-4">{{ t('channelLogs.requestChainEmpty') }}</div>
        <template v-else>
          <div class="text-caption text-medium-emphasis mb-3">
            {{ t('channelLogs.requestChainSummary', { attempts: data.attemptCount, retries: data.retryCount, channels: data.channelRetryCount }) }}
            <span v-if="data.inProgress"> · {{ t('channelLogs.requestChainInProgress') }}</span>
            <span v-else-if="!data.complete"> · {{ t('channelLogs.requestChainIncomplete') }}</span>
            <v-chip v-if="data.terminal" class="request-chain-outcome mx-1" size="x-small" variant="tonal" :color="statusColor(data.finalOutcome || 'unknown')">
              {{ t(`channelLogs.requestChainOutcome.${data.finalOutcome || 'unknown'}`) }}
            </v-chip>
            <span v-if="data.finalStatusCode"> · {{ t('channelLogs.requestChainResult', { code: data.finalStatusCode }) }}</span>
            <span v-if="data.terminal && !data.complete"> · {{ t('channelLogs.requestChainVisible', { count: data.expectedAttemptCount }) }}</span>
          </div>
          <v-timeline density="compact" side="end">
            <v-timeline-item v-for="attempt in data.attempts" :key="attempt.requestId" :dot-color="statusColor(attempt.status)" size="small">
              <div class="d-flex align-center flex-wrap ga-2">
                <span class="text-caption request-attempt-seq">{{ attempt.attemptSeq }}</span>
                <strong :title="attempt.channelUid">{{ attempt.channelName || attempt.channelUid || '—' }}</strong>
                <span v-if="attempt.interfaceType" class="text-caption">{{ attempt.interfaceType }}</span>
                <v-chip size="x-small" variant="tonal">{{ kindText(attempt.attemptKind) }}</v-chip>
                <v-chip v-if="attempt.isRetry && attempt.retryCount" size="x-small" color="warning" variant="tonal">{{ t('channelLogs.retryCount', { count: attempt.retryCount }) }}</v-chip>
                <v-chip v-if="attempt.attemptKind === 'channel_fallback' && attempt.channelRetryCount" size="x-small" variant="tonal">{{ t('channelLogs.channelRetryCount', { count: attempt.channelRetryCount }) }}</v-chip>
                <v-chip size="x-small" :color="statusColor(attempt.status)" variant="tonal">{{ statusText(attempt.status) }}</v-chip>
              </div>
              <div class="text-caption text-medium-emphasis mt-1">
                <span v-if="attempt.model">{{ attempt.model }} · </span>{{ attempt.keyMask }}
                <span v-if="attempt.parallelGroupId && groups.get(attempt.parallelGroupId)"> · {{ t('channelLogs.requestChainParallelGroup', { group: groups.get(attempt.parallelGroupId) ?? 0 }) }}</span>
                <span v-if="attempt.retryOfRequestId" :title="attempt.retryOfRequestId"> · {{ t('channelLogs.retryOf', { requestId: parentLabel(attempt.retryOfRequestId) }) }}</span>
              </div>
            </v-timeline-item>
          </v-timeline>
        </template>
      </v-card-text>
    </v-card>
  </v-dialog>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import { VProgressLinear } from 'vuetify/components/VProgressLinear'
import { VTimeline, VTimelineItem } from 'vuetify/components/VTimeline'
import { useI18n } from '../i18n'
import type { RequestAttemptsResponse } from '../services/api-types'

const props = defineProps<{ modelValue: boolean; data: RequestAttemptsResponse | null; loading: boolean; error: boolean }>()
defineEmits<{ 'update:modelValue': [_value: boolean]; refresh: [] }>()
const { t } = useI18n()
const groups = computed(() => {
  const seen = new Set<string>()
  const shadows = new Set<string>()
  for (const attempt of props.data?.attempts ?? []) {
    const group = attempt.parallelGroupId
    if (!group) continue
    seen.add(group)
    if (attempt.attemptKind === 'racing_shadow') shadows.add(group)
  }
  const visible = new Map<string, number>()
  for (const group of seen) {
    if (shadows.has(group)) visible.set(group, visible.size + 1)
  }
  return visible
})
const byId = computed(() => new Map((props.data?.attempts ?? []).map(attempt => [attempt.requestId, attempt])))
const parentLabel = (id: string) => {
  const parent = byId.value.get(id)
  return parent ? `#${parent.attemptSeq} ${parent.channelName || parent.channelUid || ''}`.trim() : id
}
const kindText = (kind?: string) => {
  return t(`channelLogs.attemptKind.${kind || 'unknown'}`)
}
const statusKeys: Record<string, string> = {
  pending: 'pending', connecting: 'connecting', first_byte: 'firstByte', streaming: 'streaming',
  completed: 'completed', failed: 'failed', cancelled: 'cancelled', canceled: 'cancelled', racing_lost: 'racingLost'
}
const statusText = (status: string) => statusKeys[status] ? t(`channelLogs.status.${statusKeys[status]}`) : status || '—'
const statusColor = (status: string): string => {
  if (status === 'completed') return 'success'
  if (status === 'failed') return 'error'
  if (status === 'racing_lost') return 'secondary'
  if (['pending', 'connecting', 'first_byte', 'streaming'].includes(status)) return 'info'
  return 'warning'
}
</script>
