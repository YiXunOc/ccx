import { describe, expect, it } from 'vitest'
import { buildManagedChannelPatch, buildStagedKeyMultiplierConfigs, buildStagedManagedKeyConfigs, listDroppedManagedChannelFields } from './managedChannelPatch'
import type { Channel } from '../services/api'

const baseChannel = {
  name: 'managed-ch',
  apiKeys: ['sk-1'],
  costMultiplier: 2,
  maxGroupMultiplier: 1.5,
  channelPaymentCurrency: 'CNY',
  channelPaymentAmount: 100,
  channelCreditCurrency: 'USD',
  channelCreditAmount: 15,
  proxyUrl: 'http://127.0.0.1:7890',
  customHeaders: { 'x-test': '1' },
  fastMode: false,
  tags: ['a'],
} as unknown as Channel

describe('buildManagedChannelPatch', () => {
  it('主卡映射未变但兄弟路由分叉时仍提交同组映射以修复分叉', () => {
    const original = { ...baseChannel, modelMapping: { A: 'B' }, protocolRoutes: [
      { kind: 'messages', index: 0, modelMapping: { A: 'B' } },
      { kind: 'chat', index: 0, modelMapping: {} },
    ] } as unknown as Channel
    expect(buildManagedChannelPatch(original, { ...original, modelMapping: { A: 'B' } }))
      .toEqual({ modelMapping: { A: 'B' } })
  })

  it('托管渠道的物理模型映射新增及清空走单卡 patch，不丢弃', () => {
    const original = { ...baseChannel, modelMapping: { A: 'B' } } as Channel
    expect(buildManagedChannelPatch(original, { ...original, modelMapping: { A: 'C' } }))
      .toEqual({ modelMapping: { A: 'C' } })
    expect(buildManagedChannelPatch(original, { ...original, modelMapping: {} }))
      .toEqual({ modelMapping: {} })
    expect(listDroppedManagedChannelFields(original, { ...original, modelMapping: {} })).toEqual([])
  })

  it('无变化时返回空对象', () => {
    expect(buildManagedChannelPatch(baseChannel, { ...baseChannel })).toEqual({})
  })

  it('表单字符串与视图数字同口径不误判，真变化才进 patch', () => {
    const patch = buildManagedChannelPatch(baseChannel, {
      ...baseChannel,
      maxGroupMultiplier: '1.5',
      costMultiplier: '3',
    })
    expect(patch).toEqual({ costMultiplier: 3 })
  })

  it('清空表单值归一化为清除口径（0/空串/空对象）', () => {
    const patch = buildManagedChannelPatch(baseChannel, {
      ...baseChannel,
      costMultiplier: '',
      maxGroupMultiplier: null,
      channelPaymentCurrency: '  ',
      channelPaymentAmount: 0,
      proxyUrl: '',
      customHeaders: undefined,
    })
    expect(patch).toEqual({
      costMultiplier: 0,
      maxGroupMultiplier: 0,
      channelPaymentCurrency: '',
      channelPaymentAmount: 0,
      proxyUrl: '',
      customHeaders: {},
    })
  })

  it('customHeaders 增删键都会产生 patch（结构比较）', () => {
    expect(buildManagedChannelPatch(baseChannel, { ...baseChannel, customHeaders: { 'x-test': '1', 'x-new': '2' } }))
      .toEqual({ customHeaders: { 'x-test': '1', 'x-new': '2' } })
    expect(buildManagedChannelPatch(baseChannel, { ...baseChannel, customHeaders: {} }))
      .toEqual({ customHeaders: {} })
  })

  it('original 为空时不产生 patch', () => {
    expect(buildManagedChannelPatch(null, { costMultiplier: 3 })).toEqual({})
    expect(buildManagedChannelPatch(undefined, { costMultiplier: 3 })).toEqual({})
  })
})

describe('listDroppedManagedChannelFields', () => {
  it('账号接口与白名单字段承载的变化不报丢弃', () => {
    const dropped = listDroppedManagedChannelFields(baseChannel, {
      ...baseChannel,
      name: 'renamed',
      apiKeys: ['sk-2'],
      proxyUrl: 'http://127.0.0.2:7890',
      costMultiplier: 5,
    })
    expect(dropped).toEqual([])
  })

  it('未承载字段变化时报丢弃（debug 兜底信号）', () => {
    const dropped = listDroppedManagedChannelFields(baseChannel, {
      ...baseChannel,
      fastMode: true,
      tags: ['a', 'b'],
    })
    expect(dropped).toEqual(['fastMode', 'tags'])
  })

  it('数字与数字字符串宽松相等不误报', () => {
    const dropped = listDroppedManagedChannelFields(baseChannel, {
      ...baseChannel,
      channelPaymentAmount: '100',
    })
    expect(dropped).toEqual([])
  })
})

describe('buildStagedKeyMultiplierConfigs', () => {
  const original = {
    ...baseChannel,
    apiKeyConfigs: [
      { key: 'sk-1', keyUid: 'uid-1', groupMultiplier: 1, consumptionPolicy: 'normal' },
      { key: 'sk-2', keyUid: 'uid-2', groupMultiplier: 2 },
    ],
  } as unknown as Channel

  it('倍率/策略无差异时返回 null', () => {
    expect(buildStagedKeyMultiplierConfigs(original, {
      ...original,
      apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid-1', groupMultiplier: '1', consumptionPolicy: 'normal' }],
    })).toBeNull()
  })

  it('倍率变化返回定位+倍率字段的 trimmed 配置', () => {
    const staged = buildStagedKeyMultiplierConfigs(original, {
      ...original,
      apiKeyConfigs: [
        { key: 'sk-1', keyUid: 'uid-1', groupMultiplier: 1, consumptionPolicy: 'normal' },
        { key: 'sk-2', keyUid: 'uid-2', groupMultiplier: 0.5, consumptionPolicy: 'opportunistic' },
      ],
    })
    expect(staged).toEqual([
      { key: 'sk-2', keyUid: 'uid-2', credentialUid: undefined, groupMultiplier: 0.5, consumptionPolicy: 'opportunistic' },
    ])
  })

  it('清空倍率（null）也是有效差异', () => {
    const staged = buildStagedKeyMultiplierConfigs(original, {
      ...original,
      apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid-1', groupMultiplier: null, consumptionPolicy: 'normal' }],
    })
    expect(staged).toEqual([
      { key: 'sk-1', keyUid: 'uid-1', credentialUid: undefined, groupMultiplier: null },
    ])
  })

  it('original 为空或无 configs 时返回 null', () => {
    expect(buildStagedKeyMultiplierConfigs(null, { apiKeyConfigs: [{ key: 'k' }] })).toBeNull()
    expect(buildStagedKeyMultiplierConfigs(original, {})).toBeNull()
  })
})

describe('buildStagedManagedKeyConfigs', () => {
  const original = { ...baseChannel, apiKeyConfigs: [
    { key: 'sk-1', keyUid: 'uid-1', credentialUid: 'cred-1', availableModels: ['alpha'], groupMultiplier: 1, consumptionPolicy: 'normal' },
    { key: 'sk-2', keyUid: 'uid-2', availableModels: ['beta'] },
  ] } as Channel

  it('sends only changed allow-list plus identity and preserves explicit empty clear', () => {
    expect(buildStagedManagedKeyConfigs(original, { apiKeyConfigs: [
      { key: 'sk-1', keyUid: 'uid-1', credentialUid: 'cred-1', availableModels: [], groupMultiplier: 1, consumptionPolicy: 'normal', sourceRemoteTokenId: 42 },
    ] })).toEqual([{ key: 'sk-1', keyUid: 'uid-1', credentialUid: 'cred-1', availableModels: [] }])
  })

  it('omits an unchanged or absent allow-list without clearing it', () => {
    expect(buildStagedManagedKeyConfigs(original, { apiKeyConfigs: [
      { key: 'sk-1', keyUid: 'uid-1', availableModels: ['alpha'] },
      { key: 'sk-2', keyUid: 'uid-2' },
    ] })).toBeNull()
  })

  it('treats an explicit empty list as unchanged against an unrestricted key', () => {
    expect(buildStagedManagedKeyConfigs({ ...original, apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid-1' }] }, {
      apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid-1', availableModels: [] }],
    })).toBeNull()
  })

  it('repairs an unrestricted sibling route even when the merged value is unchanged', () => {
    const divergent = {
      ...original,
      protocolRoutes: [
        { kind: 'messages', index: 0, apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid-1', availableModels: ['alpha'] }] },
        { kind: 'chat', index: 1, apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid-1', availableModels: [] }] },
      ],
    } as unknown as Channel
    expect(buildStagedManagedKeyConfigs(divergent, {
      apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid-1', availableModels: ['alpha'] }],
    })).toEqual([{ key: 'sk-1', keyUid: 'uid-1', credentialUid: undefined, availableModels: ['alpha'] }])
  })
  it('sends changed multiplier and allow-list on different keys without unrelated fields', () => {
    expect(buildStagedManagedKeyConfigs(original, { apiKeyConfigs: [
      { key: 'sk-1', keyUid: 'uid-1', credentialUid: 'cred-1', groupMultiplier: 2, consumptionPolicy: 'normal' },
      { key: 'sk-2', keyUid: 'uid-2', availableModels: ['gamma'] },
    ] })).toEqual([
      { key: 'sk-1', keyUid: 'uid-1', credentialUid: 'cred-1', groupMultiplier: 2 },
      { key: 'sk-2', keyUid: 'uid-2', availableModels: ['gamma'] },
    ])
  })
})

it('stages Key model mapping and explicit clearing without unrelated settings', () => {
  const original = { ...baseChannel, apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid', modelMapping: { A: 'B' }, rateLimitRpm: 10 }] } as Channel
  for (const mapping of [{ A: 'C' }, {}]) {
    expect(buildStagedManagedKeyConfigs(original, { apiKeyConfigs: [{ key: 'sk-1', keyUid: 'uid', modelMapping: mapping, rateLimitRpm: 10 }] })).toEqual([
      { key: 'sk-1', keyUid: 'uid', modelMapping: mapping },
    ])
  }
})
