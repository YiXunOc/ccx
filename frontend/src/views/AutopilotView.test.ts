// @vitest-environment jsdom
import { defineComponent, h } from 'vue'
import { flushPromises, shallowMount } from '@vue/test-utils'
import { describe, expect, it, vi } from 'vitest'
import AutopilotView from './AutopilotView.vue'
import type { SmartRoutingConfig } from '@/services/api-types'

const apiMock = vi.hoisted(() => ({
  getSmartRoutingConfig: vi.fn(),
  getAutopilotTraceStats: vi.fn().mockResolvedValue(null),
  getAutopilotTraces: vi.fn().mockResolvedValue({ traces: [] }),
  updateSmartRoutingConfig: vi.fn(),
}))
vi.mock('@/services/api', () => ({ api: apiMock }))
vi.mock('@/i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))

const panel = defineComponent({
  name: 'AutopilotModePanel',
  props: ['config', 'saving'],
  emits: ['update:config', 'set-request-logs'],
  setup() { return () => h('div') },
})

function config(enabled: boolean): SmartRoutingConfig {
  return {
    killSwitchActive: true,
    killSwitchConfigured: true,
    killSwitchForced: false,
    costPreference: 'balanced',
    rateLimitDiscoveryEnabled: false,
    keyAutoWeightEnabled: enabled,
  }
}

async function mountView() {
  apiMock.getSmartRoutingConfig.mockResolvedValue(config(true))
  const wrapper = shallowMount(AutopilotView, {
    global: { stubs: { AutopilotModePanel: panel, VIcon: true, VBtn: true, VProgressCircular: true } },
  })
  await flushPromises()
  return wrapper
}

describe('AutopilotView 按配置顺序路由', () => {
  it('稀疏提交开关并回填后端确认值', async () => {
    const wrapper = await mountView()
    const control = wrapper.findComponent(panel)
    for (const enabled of [true, false]) {
      const updated = { ...config(true), manualOrderEnabled: enabled }
      apiMock.updateSmartRoutingConfig.mockResolvedValueOnce(updated)
      control.vm.$emit('update:config', updated)
      await flushPromises()
      expect(apiMock.updateSmartRoutingConfig).toHaveBeenLastCalledWith({ manualOrderEnabled: enabled })
      expect(control.props('config').manualOrderEnabled).toBe(enabled)
    }
    wrapper.unmount()
  })
})

describe('AutopilotView 自动权重保存', () => {
  it('failed request-logging toggle update preserves backend-confirmed state', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    const wrapper = await mountView()
    const control = wrapper.findComponent(panel)
    apiMock.updateSmartRoutingConfig.mockRejectedValueOnce(new Error('save failed'))
    control.vm.$emit('set-request-logs', true)
    await flushPromises()
    expect(apiMock.updateSmartRoutingConfig).toHaveBeenLastCalledWith({ requestLogCollectionEnabled: true })
    expect(control.props('config').requestLogCollectionEnabled).toBeUndefined()
    wrapper.unmount()
    error.mockRestore()
  })
  it('启停只提交日志字段，回填状态且不替换配置对象', async () => {
    const wrapper = await mountView()
    const control = wrapper.findComponent(panel)
    const initial = control.props('config')
    for (const enabled of [true, false]) {
      apiMock.updateSmartRoutingConfig.mockResolvedValueOnce({ ...config(false), requestLogCollectionEnabled: enabled, requestLogCollectionActive: enabled })
      control.vm.$emit('set-request-logs', enabled)
      await flushPromises()
      expect(apiMock.updateSmartRoutingConfig).toHaveBeenLastCalledWith({ requestLogCollectionEnabled: enabled })
      expect(control.props('config')).toBe(initial)
      expect(initial.requestLogCollectionActive).toBe(enabled)
      expect(initial.keyAutoWeightEnabled).toBe(true)
    }
    wrapper.unmount()
  })

  it('仅提交发生变化的自动权重，并使用后端响应回填', async () => {
    apiMock.updateSmartRoutingConfig.mockResolvedValue(config(false))
    const wrapper = await mountView()
    const control = wrapper.findComponent(panel)
    control.vm.$emit('update:config', config(false))
    await flushPromises()
    expect(apiMock.updateSmartRoutingConfig).toHaveBeenLastCalledWith({ keyAutoWeightEnabled: false })
    expect(control.props('config').keyAutoWeightEnabled).toBe(false)
    expect(control.props('config').rateLimitDiscoveryEnabled).toBe(false)
    wrapper.unmount()
  })

  it('保存失败保留后端确认值，允许再次提交', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    apiMock.updateSmartRoutingConfig.mockRejectedValueOnce(new Error('save failed'))
    const wrapper = await mountView()
    const control = wrapper.findComponent(panel)
    control.vm.$emit('update:config', config(false))
    await flushPromises()
    expect(control.props('config').keyAutoWeightEnabled).toBe(true)
    expect(control.props('saving')).toBe(false)
    apiMock.updateSmartRoutingConfig.mockResolvedValueOnce(config(false))
    control.vm.$emit('update:config', config(false))
    await flushPromises()
    expect(apiMock.updateSmartRoutingConfig).toHaveBeenLastCalledWith({ keyAutoWeightEnabled: false })
    expect(control.props('config').keyAutoWeightEnabled).toBe(false)
    wrapper.unmount()
    error.mockRestore()
  })
})
