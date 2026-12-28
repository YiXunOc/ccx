<template>
  <v-card variant="outlined" rounded="lg" data-testid="price-panel">
    <v-card-title class="d-flex align-center text-subtitle-1 font-weight-bold pb-0" role="heading" aria-level="2">
      <v-icon size="20" class="mr-2" color="primary" aria-hidden="true">mdi-currency-usd</v-icon>
      {{ t('autopilot.priceTable.title') }}
    </v-card-title>
    <v-card-text>
      <p class="font-weight-medium">
        {{ t(active ? 'autopilot.priceTable.active' : 'autopilot.priceTable.inactive') }}
      </p>
      <p class="text-medium-emphasis mt-1">{{ t('autopilot.priceTable.rankHint') }}</p>
      <p v-if="loading" class="mt-2" role="status">{{ t('autopilot.priceTable.loading') }}</p>
      <p v-if="error" class="text-error mt-2" role="alert">{{ t(error) }}</p>
      <button
        v-if="loadError || refreshRequired"
        type="button"
        class="price-btn mt-2"
        data-testid="price-refresh"
        :disabled="busy"
        @click="refresh"
      >
        {{ t('app.actions.refresh') }}
      </button>
      <template v-if="rows.length">
        <div class="price-controls mt-3">
          <label>
            {{ t('autopilot.priceTable.search') }}
            <input v-model="search" type="search" class="price-field" data-testid="price-search" />
          </label>
        </div>
        <div class="price-controls mt-3">
          <button type="button" class="price-btn" :disabled="locked || !visibleRows.length" @click="toggleVisible">
            {{ t(allVisibleSelected ? 'autopilot.priceTable.unselectVisible' : 'autopilot.priceTable.selectVisible') }}
          </button>
          <label>
            {{ t('autopilot.priceTable.batchValue') }}
            <input
              v-model="batchValue"
              type="text"
              inputmode="decimal"
              class="price-field price-number"
              data-testid="price-batch-value"
              :disabled="locked"
              :aria-invalid="Number.isNaN(batchPrice) || undefined"
            />
          </label>
          <button
            type="button" class="price-btn" data-testid="price-batch-apply"
            :disabled="locked || !selectedVisible.length || batchPrice === null || Number.isNaN(batchPrice)"
            @click="applyBatch(batchValue)"
          >
            {{ t('autopilot.priceTable.applySelected') }}
          </button>
          <button
            type="button" class="price-btn" data-testid="price-batch-clear"
            :disabled="locked || !selectedVisible.length" @click="applyBatch('')"
          >
            {{ t('autopilot.priceTable.clearSelected') }}
          </button>
        </div>
        <div v-if="visibleRows.length" class="price-scroll mt-3" tabindex="0" role="region" :aria-label="t('autopilot.priceTable.title')">
          <table class="price-table">
            <thead>
              <tr>
                <th scope="col">{{ t('autopilot.priceTable.selection') }}</th>
                <th scope="col">{{ t('autopilot.priceTable.channel') }}</th>

                <th scope="col">{{ t('autopilot.priceTable.key') }}</th>
                <th scope="col">{{ t('autopilot.priceTable.price') }}</th>
                <th scope="col">{{ t('autopilot.priceTable.rank') }}</th>

                <th scope="col">{{ t('autopilot.priceTable.status') }}</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in visibleRows" :key="row.id">
                <td>
                  <input
                    v-model="selected"
                    type="checkbox"
                    :value="row.id"
                    :aria-label="`${t('autopilot.priceTable.selection')}: ${row.label}`"
                    :disabled="locked"
                  />
                </td>
                <th scope="row">{{ row.channel }}</th>

                <td>{{ row.mask }}<small v-if="row.conflict" class="text-error d-block">{{ t('autopilot.priceTable.conflictingPrices') }}</small></td>
                <td>
                  <input
                    class="price-field price-number"
                    type="text"
                    inputmode="decimal"
                    :aria-label="`${t('autopilot.priceTable.price')}: ${row.label}`"
                    :aria-invalid="Number.isNaN(row.price) || undefined"
                    :value="row.value"
                    :disabled="locked"
                    @input="edit(row, ($event.target as HTMLInputElement).value)"
                  />
                </td>
                <td data-testid="price-rank">{{ row.price === null ? '—' : ranks.get(row.price) ?? '—' }}</td>

                <td>
                  {{ t(statusLabels[row.status ?? ''] ?? 'status.unknown') }}
                  <template v-if="!row.enabled"> · {{ t('autopilot.priceTable.keyUnavailable') }}</template>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-else class="mt-3">{{ t('autopilot.priceTable.noMatches') }}</p>
        <p v-if="invalidDraft || Number.isNaN(batchPrice)" class="text-error mt-2" role="alert">
          {{ t('autopilot.priceTable.invalidPrice') }}
        </p>
        <div class="price-controls mt-3">
          <button type="button" class="price-btn price-save" data-testid="price-save" :disabled="!canSave" @click="save">
            {{ t('autopilot.priceTable.save') }}
          </button>
          <span v-if="items.length" class="text-medium-emphasis">{{ t('autopilot.priceTable.pending', { count: items.length }) }}</span>
        </div>
      </template>
      <p v-else-if="!loading && !error" class="mt-3">{{ t('autopilot.priceTable.empty') }}</p>
      <p v-if="updated !== null && !error" class="mt-2" role="status">{{ t('autopilot.priceTable.saved', { count: updated }) }}</p>
    </v-card-text>
  </v-card>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref } from 'vue'
import { useI18n } from '@/i18n'
import { api } from '@/services/api'
import { ApiError } from '@/services/api-helpers'
import type { ChannelKeyRelativePriceUpdate } from '@/services/api-types'

interface PriceRow {
  id: string
  channelUid: string
  keyHash: string
  channel: string

  mask: string
  label: string

  status?: string
  enabled: boolean
  readonly original: number | null
  conflict: boolean
}

const statusLabels: Record<string, string> = {
  active: 'status.normal',
  suspended: 'status.paused',
  disabled: 'status.disabled',
  partial: 'status.partial',
}

defineProps<{ active: boolean }>()
const { t } = useI18n()
const rows = ref<PriceRow[]>([])
const drafts = reactive(new Map<string, { value: string; readonly original: number | null }>())
const selected = ref(new Set<string>())
const search = ref('')

const batchValue = ref('')
const loading = ref(false)
const saving = ref(false)
const updated = ref<number | null>(null)
const busy = computed(() => loading.value || saving.value)
const loadError = ref(false)
const writeError = ref('')
const refreshRequired = ref<'stale' | 'readbackError' | null>(null)
const locked = computed(() => busy.value || loadError.value || refreshRequired.value !== null)
const error = computed(() => refreshRequired.value
  ? `autopilot.priceTable.${refreshRequired.value}`
  : loadError.value ? 'autopilot.priceTable.loadError' : writeError.value)

function parsePrice(value: string) {
  const text = value.trim()
  if (!text) return null
  if (!/^[+-]?(?:\d+(?:[.,]\d*)?|[.,]\d+)(?:e[+-]?\d+)?$/i.test(text)) return NaN
  const price = Number(text.replace(',', '.'))
  return Number.isFinite(price) && price >= 0 ? price : NaN
}

const batchPrice = computed(() => parsePrice(batchValue.value))
const editedRows = computed(() => rows.value.map(row => {
  const draft = drafts.get(row.id)
  const value = draft?.value ?? (row.conflict ? '' : String(row.original ?? ''))
  return { ...row, draft, value, price: draft ? parsePrice(value) : row.conflict ? null : row.original }
}))

const visibleRows = computed(() => {
  const query = search.value.trim().toLowerCase()
  return editedRows.value.filter(row => row.label.toLowerCase().includes(query))
})
const selectedVisible = computed(() => visibleRows.value.filter(row => selected.value.has(row.id)))
const allVisibleSelected = computed(() => visibleRows.value.length > 0 && selectedVisible.value.length === visibleRows.value.length)
const ranks = computed(() => {
  const prices = [...new Set(editedRows.value.flatMap(({ price }) => price === null || Number.isNaN(price) ? [] : [price]))]
  prices.sort((left, right) => left - right)
  return new Map(prices.map((price, index) => [price, index + 1]))
})
const items = computed<ChannelKeyRelativePriceUpdate[]>(() => editedRows.value.flatMap(({ channelUid, keyHash, draft, price, conflict }) => {
  if (!draft || (!conflict && price === draft.original)) return []
  return [{ channelUid, keyHash, relativePrice: price, previousRelativePrice: draft.original }]
}))
const invalidDraft = computed(() => items.value.some(item => Number.isNaN(item.relativePrice)))
const canSave = computed(() => !locked.value && !invalidDraft.value && items.value.length > 0)

function edit(row: PriceRow, value: string) {
  const draft = drafts.get(row.id)
  const original = draft ? draft.original : row.original
  if (!row.conflict && value === String(row.original ?? '')) drafts.delete(row.id)
  else drafts.set(row.id, { value, original })
  updated.value = null
}

function toggleVisible() {
  const deselect = allVisibleSelected.value
  for (const row of visibleRows.value) {
    if (deselect) selected.value.delete(row.id)
    else selected.value.add(row.id)
  }
}

function applyBatch(value: string) {
  if (locked.value || Number.isNaN(parsePrice(value))) return
  for (const row of selectedVisible.value) edit(row, value)
}

async function load() {
  loading.value = true
  try {
    const { channels } = await api.getChannelsV2()
    rows.value = (channels ?? []).flatMap((channel) => {
      const grouped = new Map<string, PriceRow>()
      for (const key of channel.keys ?? []) {
        const { channelUid, keyHash } = key
        if (!channelUid || !keyHash) continue
        const name = channel.name || channel.channelUid
        const mask = key.keyMask || '—'
        const original = key.relativePrice ?? null
        const row = grouped.get(keyHash)
        if (row) {
          row.enabled ||= key.enabled
          row.conflict ||= key.relativePriceConflict === true || row.original !== original
          continue
        }
        grouped.set(keyHash, {
          id: JSON.stringify([channel.channelUid, keyHash]), channelUid, keyHash,
          channel: name, mask, label: `${name} / ${mask}`,
          status: channel.status, enabled: key.enabled, original, conflict: key.relativePriceConflict === true,
        })
      }
      return [...grouped.values()]
    })
    const liveRows = new Map(rows.value.map(row => [row.id, row]))
    for (const [id, draft] of drafts) {
      const live = liveRows.get(id)
      // A routine refresh never rebases a pending write onto a newer live price.
      if (!live || (!live.conflict && parsePrice(draft.value) === draft.original) || refreshRequired.value === 'readbackError' ||
        (refreshRequired.value === 'stale' && live.original !== draft.original)) drafts.delete(id)
    }
    for (const id of selected.value) {
      if (!liveRows.has(id)) selected.value.delete(id)
    }

    loadError.value = false
    writeError.value = ''
    refreshRequired.value = null
  } catch {
    loadError.value = true
  } finally {
    loading.value = false
  }
}

function refresh() {
  if (!busy.value) return load()
}

async function save() {
  if (!canSave.value) return
  saving.value = true
  writeError.value = ''
  updated.value = null
  try {
    const result = await api.updateChannelKeyRelativePrices(items.value)
    refreshRequired.value = 'readbackError'
    updated.value = result.updated
    await load()
  } catch (error) {
    if (error instanceof ApiError && error.status === 409) refreshRequired.value = 'stale'
    else writeError.value = 'autopilot.priceTable.saveError'
  } finally {
    saving.value = false
  }
}

onMounted(refresh)
defineExpose({ refresh })
</script>

<style scoped>
.price-controls { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
.price-controls label { display: inline-flex; flex-wrap: wrap; align-items: center; gap: 6px; }
.price-scroll { overflow-x: auto; }
.price-table { width: 100%; border-collapse: collapse; }
.price-table th, .price-table td {
  padding: 8px;
  text-align: start;
  border-bottom: thin solid rgba(var(--v-border-color), var(--v-border-opacity));
}
.price-table thead th { white-space: nowrap; }
.price-field, .price-btn {
  padding: 5px 8px;
  border: thin solid rgba(var(--v-border-color), .5);
  border-radius: 4px;
}
.price-field { max-width: 100%; background-color: rgb(var(--v-theme-surface)); }
.price-number { width: 8rem; }
.price-field[aria-invalid='true'] { border-color: rgb(var(--v-theme-error)); }
.price-btn { color: rgb(var(--v-theme-primary)); }
.price-save { color: rgb(var(--v-theme-on-primary)); background-color: rgb(var(--v-theme-primary)); }
.price-btn:disabled { opacity: .5; }
</style>
