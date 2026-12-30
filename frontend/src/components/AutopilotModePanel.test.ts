// @vitest-environment jsdom
import { defineComponent, h, nextTick } from 'vue'
import { mount } from '@vue/test-utils'
import { describe, expect, it, vi } from 'vitest'

import AutopilotModePanel from './AutopilotModePanel.vue'
import type { SmartRoutingConfig } from '@/services/api-types'
import zhCN from '@/locales/zh-CN.json'
import en from '@/locales/en.json'
import id from '@/locales/id.json'
import vuetify from '@/plugins/vuetify'

vi.hoisted(() => {
  vi.stubGlobal('CSS', { supports: () => false })
})

vi.mock('@/i18n', () => ({
  useI18n: () => ({ t: (key: string) => key }),
}))

const VSwitchStub = defineComponent({
  name: 'VSwitch',
  props: {
    modelValue: { type: Boolean, required: true },
    disabled: { type: Boolean, default: false },
    label: { type: String, default: '' },
  },
  emits: ['update:modelValue'],
  setup(props, { emit }) {
    return () => h('button', {
      class: props.label.includes('killSwitch')
        ? 'kill-switch-control'
        : props.label === 'autopilot.modePanel.manualOrder'
          ? 'manual-order-control'
        : props.label.includes('channelPreference')
          ? 'channel-preference-control'
          : props.label.includes('affinityPriority')
            ? 'affinity-priority-control'
            : props.label.includes('rateLimitDiscovery')
            ? 'rate-limit-control'
            : props.label.includes('keyAutoWeight')
              ? 'auto-weight-control'
              : 'racing-control',
      disabled: props.disabled,
      'data-model': String(props.modelValue),
      onClick: () => emit('update:modelValue', !props.modelValue),
    }, props.label)
  },
})

const VSelectStub = defineComponent({
  name: 'VSelect',
  props: {
    disabled: { type: Boolean, default: false },
  },
  setup(props) {
    return () => h('select', {
      class: 'select-control',
      disabled: props.disabled,
    })
  },
})

const VBtnStub = defineComponent({
  name: 'VBtn',
  props: {
    color: { type: String, default: '' },
    disabled: { type: Boolean, default: false },
  },
  emits: ['click'],
  setup(props, { emit, slots, attrs }) {
    return () => h('button', {
      class: attrs['data-testid'] ? undefined : props.color === 'primary' ? 'save-button' : 'reset-button',
      disabled: props.disabled,
      onClick: () => emit('click'),
    }, slots.default?.())
  },
})

const passthroughStub = defineComponent({
  setup(_, { slots }) {
    return () => h('div', slots.default?.())
  },
})

function config(overrides: Partial<SmartRoutingConfig> = {}): SmartRoutingConfig {
  return {
    killSwitchActive: false,
    killSwitchConfigured: false,
    killSwitchForced: false,
    costPreference: 'balanced',
    requestLogCollectionEnabled: false,
    scenario: 'auto',
    racingEnabled: true,
    affinityPriorityEnabled: false,
    rateLimitDiscoveryEnabled: true,
    ...overrides,
  }
}

function mountPanel(value: SmartRoutingConfig) {
  return mount(AutopilotModePanel, {
    props: { config: value, saving: false },
    global: {
      stubs: {
        VAlert: passthroughStub,
        VBtn: VBtnStub,
        VCard: passthroughStub,
        VCardText: passthroughStub,
        VCardTitle: passthroughStub,
        VDialog: passthroughStub,
        VIcon: passthroughStub,
        VSelect: VSelectStub,
        VSwitch: VSwitchStub,
      },
    },
  })
}

describe('AutopilotModePanel KillSwitch', () => {
  it('普通状态下切换 KillSwitch 会立即提交', async () => {
    const wrapper = mountPanel(config())
    const toggle = wrapper.get('.kill-switch-control')

    expect(toggle.attributes('disabled')).toBeUndefined()
    expect(wrapper.get('.save-button').attributes('disabled')).toBeDefined()

    await toggle.trigger('click')

    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0].killSwitchActive).toBe(true)
    expect(wrapper.get('.save-button').attributes('disabled')).toBeDefined()
  })

  it('配置急停可立即关闭，并保留 configured/forced 响应状态', async () => {
    const wrapper = mountPanel(config({
      killSwitchActive: true,
      killSwitchConfigured: true,
    }))

    await wrapper.get('.kill-switch-control').trigger('click')

    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0]).toMatchObject({
      killSwitchActive: false,
      killSwitchConfigured: true,
      killSwitchForced: false,
    })
  })

  it('环境变量强制急停时禁用开关、显示来源并保持其他设置禁用', () => {
    const wrapper = mountPanel(config({
      killSwitchActive: true,
      killSwitchConfigured: false,
      killSwitchForced: true,
    }))

    expect(wrapper.get('.kill-switch-control').attributes('disabled')).toBeDefined()
    expect(wrapper.text()).toContain('autopilot.modePanel.killSwitchForced')
    expect(wrapper.findAll('.select-control')).toHaveLength(2)
    expect(wrapper.findAll('.select-control').every(select => select.attributes('disabled') !== undefined)).toBe(true)
  })

  it('后端确认前保持旧值，props 更新后同步新值', async () => {
    const wrapper = mountPanel(config())

    await wrapper.get('.kill-switch-control').trigger('click')
    expect(wrapper.get('.kill-switch-control').attributes('data-model')).toBe('false')

    await wrapper.setProps({
      config: config({
        killSwitchActive: true,
        killSwitchConfigured: true,
      }),
    })
    await nextTick()

    expect(wrapper.get('.kill-switch-control').attributes('data-model')).toBe('true')
  })

  it('props 更新时同步 configured/forced 状态', async () => {
    const wrapper = mountPanel(config())

    await wrapper.setProps({
      config: config({
        killSwitchActive: true,
        killSwitchConfigured: false,
        killSwitchForced: true,
      }),
    })
    await nextTick()

    expect(wrapper.get('.kill-switch-control').attributes('data-model')).toBe('true')
    expect(wrapper.get('.kill-switch-control').attributes('disabled')).toBeDefined()
    expect(wrapper.text()).toContain('autopilot.modePanel.killSwitchForced')
  })

  it('按配置顺序开关默认关闭，保存并回显', async () => {
    const wrapper = mountPanel(config())
    expect(wrapper.get('.manual-order-control').attributes('data-model')).toBe('false')
    await wrapper.get('.manual-order-control').trigger('click')
    expect(wrapper.text()).toContain('autopilot.manualOrderDesc.balanced')
    await wrapper.get('.save-button').trigger('click')
    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0]).toMatchObject({ manualOrderEnabled: true })
    await wrapper.setProps({ config: config({ manualOrderEnabled: true }) })
    await wrapper.get('.manual-order-control').trigger('click')
    await wrapper.get('.reset-button').trigger('click')
    expect(wrapper.get('.manual-order-control').attributes('data-model')).toBe('true')
  })

  it('竞速开关纳入整卡保存且不触发急停即时提交', async () => {
    const wrapper = mountPanel(config({ racingEnabled: true }))

    await wrapper.get('.racing-control').trigger('click')
    expect(wrapper.emitted('update:config')).toBeUndefined()
    expect(wrapper.get('.save-button').attributes('disabled')).toBeUndefined()

    await wrapper.get('.save-button').trigger('click')
    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0]).toMatchObject({
      killSwitchActive: false,
      racingEnabled: false,
    })
  })

  it('不显示旧协议评分开关，保存其他设置时不再提交旧字段', async () => {
    const wrapper = mountPanel(Object.assign(config(), { channelPreferenceEnabled: false }))

    expect(wrapper.find('.channel-preference-control').exists()).toBe(false)
    await wrapper.get('.racing-control').trigger('click')
    await wrapper.get('.save-button').trigger('click')
    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0]).not.toHaveProperty('channelPreferenceEnabled')
  })

  it('三种语言不再包含旧协议评分开关文案', () => {
    for (const messages of [zhCN, en, id]) {
      expect(messages).not.toHaveProperty('autopilot.modePanel.channelPreference')
      expect(messages).not.toHaveProperty('autopilot.modePanel.channelPreferenceHint')
    }
  })

  it('亲和优先开关缺省关闭，开启后随整卡保存并能回显和重置', async () => {
    const wrapper = mountPanel(config({ affinityPriorityEnabled: undefined }))
    const toggle = wrapper.get('.affinity-priority-control')
    expect(toggle.attributes('data-model')).toBe('false')
    expect(wrapper.get('.save-button').attributes('disabled')).toBeDefined()

    await toggle.trigger('click')
    expect(wrapper.emitted('update:config')).toBeUndefined()
    expect(wrapper.get('.save-button').attributes('disabled')).toBeUndefined()
    await wrapper.get('.reset-button').trigger('click')
    expect(toggle.attributes('data-model')).toBe('false')

    await toggle.trigger('click')
    await wrapper.get('.save-button').trigger('click')
    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0].affinityPriorityEnabled).toBe(true)
    await wrapper.setProps({ config: config({ affinityPriorityEnabled: true }) })
    expect(toggle.attributes('data-model')).toBe('true')
  })

  it('限流开关读取 false，切换后随保存提交且重置可恢复', async () => {
    const wrapper = mountPanel(config({ rateLimitDiscoveryEnabled: false }))
    const toggle = wrapper.get('.rate-limit-control')
    expect(toggle.attributes('data-model')).toBe('false')
    expect(wrapper.get('.save-button').attributes('disabled')).toBeDefined()
    await toggle.trigger('click')
    expect(wrapper.emitted('update:config')).toBeUndefined()
    expect(wrapper.get('.save-button').attributes('disabled')).toBeUndefined()
    await wrapper.get('.reset-button').trigger('click')
    expect(toggle.attributes('data-model')).toBe('false')
    await toggle.trigger('click')
    await wrapper.get('.save-button').trigger('click')
    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0].rateLimitDiscoveryEnabled).toBe(true)
    await wrapper.setProps({ config: config({ rateLimitDiscoveryEnabled: true }) })
    expect(toggle.attributes('data-model')).toBe('true')
  })

  it('限流开关文案在三种语言中存在', () => {
    for (const messages of [zhCN, en, id]) {
      expect(messages['autopilot.modePanel.rateLimitDiscovery']).toBeTruthy()
      expect(messages['autopilot.modePanel.rateLimitDiscoveryHint']).toBeTruthy()
    }
  })

  it('自动权重缺省开启，位于限流下方，急停时仍能单独保存关闭', async () => {
    const wrapper = mountPanel(config({ killSwitchActive: true, rateLimitDiscoveryEnabled: false }))
    const toggle = wrapper.get('.auto-weight-control')
    expect(toggle.attributes('data-model')).toBe('true')
    expect(toggle.attributes('disabled')).toBeUndefined()
    const switches = wrapper.findAllComponents(VSwitchStub)
    expect(switches.map(control => control.props('label')).slice(-3)).toEqual([
      'autopilot.modePanel.keyAutoWeight',
      'autopilot.modePanel.affinityPriority',
      'autopilot.modePanel.requestLogsEnable',
    ])
    await toggle.trigger('click')
    expect(wrapper.emitted('update:config')).toBeUndefined()
    expect(wrapper.get('.save-button').attributes('disabled')).toBeUndefined()
    await wrapper.get('.save-button').trigger('click')
    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0]).toMatchObject({
      keyAutoWeightEnabled: false,
      rateLimitDiscoveryEnabled: false,
      killSwitchActive: true,
    })
  })

  it('自动权重 false 回显、重置和保存后 props 同步', async () => {
    const wrapper = mountPanel(config({ keyAutoWeightEnabled: false }))
    const toggle = wrapper.get('.auto-weight-control')
    expect(toggle.attributes('data-model')).toBe('false')
    await toggle.trigger('click')
    await wrapper.get('.reset-button').trigger('click')
    expect(toggle.attributes('data-model')).toBe('false')
    expect(wrapper.get('.save-button').attributes('disabled')).toBeDefined()
    await toggle.trigger('click')
    await wrapper.get('.save-button').trigger('click')
    expect(wrapper.emitted<SmartRoutingConfig[]>('update:config')?.[0]?.[0].keyAutoWeightEnabled).toBe(true)
    await wrapper.setProps({ config: config({ keyAutoWeightEnabled: true }) })
    expect(toggle.attributes('data-model')).toBe('true')
    expect(wrapper.get('.save-button').attributes('disabled')).toBeDefined()
    await wrapper.setProps({ config: config({ keyAutoWeightEnabled: false }) })
    expect(toggle.attributes('data-model')).toBe('false')
  })

  it('自动权重三种语言均提供标签及说明', () => {
    for (const messages of [zhCN, en, id]) {
      expect(messages).toHaveProperty(['autopilot.modePanel.keyAutoWeight'])
      expect(messages).toHaveProperty(['autopilot.modePanel.keyAutoWeightHint'])
    }
  })

  it('三种语言均提供亲和优先开关文案', () => {
    for (const messages of [zhCN, en, id]) {
      expect(messages['autopilot.modePanel.affinityPriority']).toBeTruthy()
      expect(messages['autopilot.modePanel.affinityPriorityHint']).toBeTruthy()
    }
  })

  it('三种语言说明环境变量强制急停来源', () => {
    const key = 'autopilot.modePanel.killSwitchForced'
    expect(zhCN[key]).toContain('AUTOPILOT_KILL_SWITCH')
    expect(en[key]).toContain('AUTOPILOT_KILL_SWITCH')
    expect(id[key]).toContain('AUTOPILOT_KILL_SWITCH')
  })
})

it('uses the real logging switch without changing state before confirmation or backend success', async () => {
  const wrapper = mount(AutopilotModePanel, {
    attachTo: document.body,
    props: { config: config(), saving: false },
    global: { plugins: [vuetify], stubs: { VDialog: passthroughStub, VProgressCircular: true } },
  })
  try {
    const toggle = wrapper.get<HTMLInputElement>('input[aria-label="autopilot.modePanel.requestLogsEnable"]')
    expect(wrapper.get(`[id="${toggle.attributes('aria-describedby')}"]`).text()).toBe('autopilot.modePanel.requestLogsHint')
    expect(toggle.element.checked).toBe(false)
    toggle.element.click()
    await nextTick()
    expect(wrapper.emitted('set-request-logs')).toBeUndefined()
    await wrapper.get('[data-testid="request-log-cancel"]').trigger('click')
    expect(toggle.element.checked).toBe(false)
    toggle.element.click()
    await nextTick()
    await wrapper.get('[data-testid="request-log-confirm"]').trigger('click')
    expect(wrapper.emitted('set-request-logs')).toEqual([[true]])
    expect(toggle.element.checked).toBe(false)

    await wrapper.setProps({ config: config({ requestLogCollectionEnabled: true, requestLogCollectionActive: true }) })
    expect(toggle.element.checked).toBe(true)
    expect(wrapper.find('[data-testid="request-log-status"]').exists()).toBe(true)
    toggle.element.click()
    await nextTick()
    expect(wrapper.emitted('set-request-logs')).toEqual([[true], [false]])
    await wrapper.setProps({ saving: true })
    expect(toggle.element.disabled).toBe(true)
    await wrapper.setProps({ saving: false })
    expect(toggle.element.checked).toBe(true)
    expect(wrapper.emitted('update:config')).toBeUndefined()
    await wrapper.setProps({ config: config() })
    expect(toggle.element.checked).toBe(false)
  } finally {
    wrapper.unmount()
  }
})

it('shows an inactive configured collector as off and still allows retry or disable', async () => {
  const wrapper = mountPanel(config({ requestLogCollectionEnabled: true, requestLogCollectionActive: false }))
  const toggle = wrapper.get('[data-testid="request-log-switch"]')
  expect(toggle.attributes('data-model')).toBe('false')
  expect(wrapper.text()).toContain('autopilot.modePanel.requestLogsUnavailable')
  await toggle.trigger('click')
  await wrapper.get('[data-testid="request-log-confirm"]').trigger('click')
  expect(wrapper.emitted('set-request-logs')).toEqual([[true]])
  await wrapper.get('[data-testid="request-log-disable"]').trigger('click')
  expect(wrapper.emitted('set-request-logs')).toEqual([[true], [false]])
  wrapper.unmount()
})

it('provides logging switch guidance in every locale', () => {
  for (const messages of [zhCN, en, id]) {
    expect(messages).toHaveProperty(['autopilot.modePanel.requestLogsHint'], expect.any(String))
  }
})
