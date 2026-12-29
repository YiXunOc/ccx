import type { Channel } from '../services/api'
import { normalizeMaxGroupMultiplier } from './channelPayload'
import { EDIT_CHANNEL_PAYLOAD_KEYS } from './editChannelPayload'
import { isStructurallyEqual } from './structuralSharing'

function normalizePositiveOrZero(value: unknown): number {
  const parsed = Number(value)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0
}

function normalizeTrimmed(value: unknown): string {
  return (value ?? '').toString().trim()
}

function normalizeHeaders(value: unknown): Record<string, string> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return {}
  return value as Record<string, string>
}

/**
 * 托管账号渠道编辑保存时，账号接口（PUT /accounts）不承载、需经单卡更新下发的渠道级字段，
 * 及其与 buildChannelPayload 下发口径一致的归一化器（0/空=清除）。
 */
const CHANNEL_PATCH_NORMALIZERS: Readonly<Record<string, (value: unknown) => unknown>> = {
  costMultiplier: normalizePositiveOrZero,
  maxGroupMultiplier: (value) => normalizeMaxGroupMultiplier(value) ?? 0,
  channelPaymentCurrency: normalizeTrimmed,
  channelPaymentAmount: normalizePositiveOrZero,
  channelCreditCurrency: normalizeTrimmed,
  channelCreditAmount: normalizePositiveOrZero,
  proxyUrl: normalizeTrimmed,
  customHeaders: normalizeHeaders,
  modelMapping: normalizeHeaders,
}

/** 账号接口（凭证池/名称/地址）或独立特例（website/remark）已承载的字段，不参与丢弃检测。 */
const ACCOUNT_BORNE_FIELDS = new Set(['name', 'apiKeys', 'apiKeyConfigs', 'baseUrl', 'baseUrls', 'website', 'remark'])

/**
 * 比较托管账号渠道编辑前后的渠道级字段，返回需要经单卡更新下发的 patch（空对象=无变化）。
 * 表单原始值（字符串/数字/null）与渠道视图值统一归一化后比较，避免形态差异误判变化。
 */
export function buildManagedChannelPatch(
  original: Channel | null | undefined,
  next: Record<string, unknown>,
): Record<string, unknown> {
  if (!original) return {}
  const originalRecord = original as unknown as Record<string, unknown>
  const patch: Record<string, unknown> = {}
  for (const [field, normalize] of Object.entries(CHANNEL_PATCH_NORMALIZERS)) {
    const before = normalize(originalRecord[field])
    const after = normalize(next[field])
    const siblingMappingDiverged = field === 'modelMapping' && original.protocolRoutes?.some(route =>
      !isStructurallyEqual(normalizeHeaders(route.modelMapping), after),
    )
    if (!isStructurallyEqual(before, after) || siblingMappingDiverged) {
      patch[field] = after
    }
  }
  return patch
}

/**
 * 托管账号保存链路不会持久化、但编辑前后发生了变化的字段名清单（debug 日志兜底用）。
 * 覆盖账号接口与 website/remark 特例承载的字段及 CHANNEL_PATCH_NORMALIZERS 已下发字段；
 * 数字与数字字符串按数值宽松相等，避免表单原始值形态差异误报。
 */
export function listDroppedManagedChannelFields(
  original: Channel | null | undefined,
  next: Record<string, unknown>,
): string[] {
  if (!original) return []
  const originalRecord = original as unknown as Record<string, unknown>
  const dropped: string[] = []
  for (const key of EDIT_CHANNEL_PAYLOAD_KEYS) {
    if (ACCOUNT_BORNE_FIELDS.has(key) || key in CHANNEL_PATCH_NORMALIZERS) continue
    if (!(key in next)) continue
    if (!looselyEqual(originalRecord[key], next[key])) {
      dropped.push(key)
    }
  }
  return dropped
}

function looselyEqual(a: unknown, b: unknown): boolean {
  if (isStructurallyEqual(a, b)) return true
  if (a === null || a === undefined || a === '' || b === null || b === undefined || b === '') return false
  const na = Number(a)
  const nb = Number(b)
  return Number.isFinite(na) && Number.isFinite(nb) && na === nb
}

type KeyMultiplierConfigLike = {
  key?: string
  keyUid?: string
  credentialUid?: string
  groupMultiplier?: number | null
  consumptionPolicy?: 'normal' | 'opportunistic' | null
}

type ManagedKeyConfigLike = KeyMultiplierConfigLike & {
  availableModels?: string[]
  modelMapping?: Record<string, string>
}

function stringListsEqual(a: string[] | undefined, b: string[] | undefined): boolean {
  return isStructurallyEqual(a, b)
}

/** Stage changed per-key managed fields only; an explicit [] remains a clear. */
export function buildStagedManagedKeyConfigs(
  original: Channel | null | undefined,
  next: Record<string, unknown>,
): Array<ManagedKeyConfigLike> | null {
  if (!original) return null
  const originalConfigs = (original as unknown as Record<string, unknown>).apiKeyConfigs as ManagedKeyConfigLike[] | undefined
  const nextConfigs = next.apiKeyConfigs as ManagedKeyConfigLike[] | undefined
  if (!nextConfigs?.length) return null

  const staged: Array<ManagedKeyConfigLike> = []
  for (const nextCfg of nextConfigs) {
    const before = originalConfigs?.find(cfg =>
      (nextCfg.keyUid && cfg.keyUid === nextCfg.keyUid)
      || (nextCfg.credentialUid && cfg.credentialUid === nextCfg.credentialUid)
      || (nextCfg.key && cfg.key === nextCfg.key),
    )
    const multiplierChanged = 'groupMultiplier' in nextCfg
      && !looselyEqual(before?.groupMultiplier ?? null, nextCfg.groupMultiplier ?? null)
    const policyChanged = 'consumptionPolicy' in nextCfg
      && (before?.consumptionPolicy ?? null) !== (nextCfg.consumptionPolicy ?? null)
    const siblingAllowlistDiverged = original.protocolRoutes?.some(route => {
      const routeConfig = route.apiKeyConfigs?.find(cfg =>
        (nextCfg.keyUid && cfg.keyUid === nextCfg.keyUid)
        || (nextCfg.credentialUid && cfg.credentialUid === nextCfg.credentialUid)
        || (nextCfg.key && cfg.key === nextCfg.key),
      )
      return !stringListsEqual(routeConfig?.availableModels ?? [], nextCfg.availableModels)
    }) ?? false
    const availableModelsChanged = Array.isArray(nextCfg.availableModels)
      && (!stringListsEqual(before?.availableModels ?? [], nextCfg.availableModels) || siblingAllowlistDiverged)
    const modelMappingChanged = nextCfg.modelMapping !== undefined
      && !isStructurallyEqual(before?.modelMapping ?? {}, nextCfg.modelMapping)
    if (!multiplierChanged && !policyChanged && !availableModelsChanged && !modelMappingChanged) continue
    staged.push({
      key: nextCfg.key,
      keyUid: nextCfg.keyUid,
      credentialUid: nextCfg.credentialUid,
      ...(multiplierChanged ? { groupMultiplier: nextCfg.groupMultiplier ?? null } : {}),
      ...(policyChanged ? { consumptionPolicy: nextCfg.consumptionPolicy ?? null } : {}),
      ...(availableModelsChanged ? { availableModels: [...nextCfg.availableModels!] } : {}),
      ...(modelMappingChanged ? { modelMapping: { ...nextCfg.modelMapping } } : {}),
    })
  }
  return staged.length > 0 ? staged : null
}

export const buildStagedKeyMultiplierConfigs = buildStagedManagedKeyConfigs
