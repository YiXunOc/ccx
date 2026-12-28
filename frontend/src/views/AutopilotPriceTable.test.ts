// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import AutopilotView from './AutopilotView.vue'
import zhMessages from '@/locales/zh-CN.json'

const zh: Record<string, string> = zhMessages
vi.mock('@/i18n', () => ({ useI18n: () => ({ t: (key: string) => zh[key] ?? key }) }))
vi.mock('@/stores/auth', () => ({ useAuthStore: () => ({ apiKey: null }) }))

const channels = (relativePrice?: number) => ({
  schemaVersion: 1,
  channels: [{
    channelUid: 'physical-chat',
    name: 'Example channel',
    status: 'active',
    protocols: [{ channelUid: 'physical-chat', kind: 'chat', index: 2, status: 'active' }],
    keys: [{ channelUid: 'physical-chat', keyMask: 'masked-chat', keyHash: 'hash-chat', enabled: true, relativePrice }],
  }],
  capabilities: [],
})

const routingConfig = {
  killSwitchActive: true,
  killSwitchConfigured: false,
  killSwitchForced: true,
  manualOrderEnabled: true,
  costPreference: 'balanced',
  rateLimitDiscoveryEnabled: false,
}

function mockFetch(initial = channels(), config = routingConfig) {
  let response = initial
  let writeStatus = 200
  let readStatus = 200
  const fetchMock = vi.fn(async (path: string, options?: RequestInit) => {
    switch (path) {
      case '/api/smart-routing/config': return Response.json(config)
      case '/api/traces/stats': return Response.json(null)
      case '/api/traces?limit=50': return Response.json({ traces: [] })
      case '/api/channels': return Response.json(response, { status: readStatus })
      case '/api/channel-key-relative-prices': {
        expect(options?.method).toBe('PUT')
        if (writeStatus !== 200) return Response.json({ error: 'request failed' }, { status: writeStatus })
        const { items } = JSON.parse(String(options?.body)) as { items: { channelUid: string; keyHash: string; relativePrice: number | null }[] }
        response = { ...response, channels: response.channels.map(channel => ({ ...channel, keys: channel.keys.map(key => {
          const item = items.find(row => row.keyHash === key.keyHash && channel.keys.some(member => member.channelUid === row.channelUid && member.keyHash === row.keyHash))
          return item ? { ...key, relativePrice: item.relativePrice ?? undefined } : key
        }) })) }
        return Response.json({ updated: items.length })
      }
      default: throw new Error(`Unexpected request: ${path}`)
    }
  })
  vi.stubGlobal('fetch', fetchMock)
  return {
    fetchMock,
    setChannels: (current: ReturnType<typeof channels>) => { response = current },
    failWrites: (status: number) => { writeStatus = status },
    failReads: (status: number) => { readStatus = status },
    writes: () => fetchMock.mock.calls.filter(([url]) => url.endsWith('/channel-key-relative-prices'))
      .map(([, options]) => JSON.parse(String(options?.body))),
    reads: () => fetchMock.mock.calls.filter(([url]) => url === '/api/channels').length,
  }
}

async function openView() {
  const wrapper = mount(AutopilotView, {
    global: { stubs: {
      AutopilotModePanel: true,
      AutopilotDiagnosePanel: true,
      AutopilotTraceStats: true,
      AutopilotTraceTable: true,
      AutopilotTraceDetailDialog: true,
      VBtn: { template: '<button type="button"><slot /></button>' },
      VIcon: true,
      VAlert: true,
      VProgressCircular: true,
      VCard: { template: '<section><slot /></section>' },
      VCardTitle: { template: '<div><slot /></div>' },
      VCardText: { template: '<div><slot /></div>' },
    } },
  })
  await flushPromises()
  return wrapper
}

afterEach(() => vi.unstubAllGlobals())

describe('Autopilot price table', () => {
  it('sits between the mode and diagnosis panels and saves zero explicitly, then reads it back', async () => {
    const { fetchMock } = mockFetch()
    const wrapper = await openView()
    const panel = wrapper.get('[data-testid="price-panel"]')
    expect(panel.text()).toContain('智能路由价格表')
    expect(panel.get('div.d-flex.align-center.text-subtitle-1.font-weight-bold.pb-0').text()).toBe('智能路由价格表')
    expect(panel.text()).toContain(zh['autopilot.priceTable.inactive'])
    expect(panel.element.previousElementSibling?.tagName).toBe('AUTOPILOT-MODE-PANEL-STUB')
    expect(panel.element.nextElementSibling?.tagName).toBe('AUTOPILOT-DIAGNOSE-PANEL-STUB')
    expect(panel.text()).toContain('masked-chat')
    await panel.get('tbody input:not([type="checkbox"])').setValue('0')
    expect(fetchMock.mock.calls.filter(([url]) => url.endsWith('/channel-key-relative-prices'))).toHaveLength(0)
    await panel.get('[data-testid="price-save"]').trigger('click')
    await flushPromises()
    const writes = fetchMock.mock.calls.filter(([url]) => url.endsWith('/channel-key-relative-prices'))
    expect(writes).toHaveLength(1)
    expect(JSON.parse(String(writes[0][1]?.body))).toEqual({ items: [{
      channelUid: 'physical-chat', keyHash: 'hash-chat', relativePrice: 0, previousRelativePrice: null,
    }] })
    expect(fetchMock.mock.calls.filter(([url]) => url === '/api/channels')).toHaveLength(2)
    expect((panel.get('tbody input:not([type="checkbox"])').element as HTMLInputElement).value).toBe('0')
    expect(panel.get('[data-testid="price-save"]').attributes('disabled')).toBeDefined()
    wrapper.unmount()
  })

  it('refreshes the live channels from the page control without replacing unchanged mode config', async () => {
    const backend = mockFetch(channels(6))
    const wrapper = await openView()
    const mode = wrapper.getComponent({ name: 'AutopilotModePanel' })
    const currentConfig = mode.props('config')
    const price = wrapper.get<HTMLInputElement>('tbody input:not([type="checkbox"])')
    expect(price.element.value).toBe('6')
    backend.setChannels(channels(12))
    await wrapper.get('button[prepend-icon="mdi-refresh"]').trigger('click')
    await flushPromises()
    expect(backend.reads()).toBe(2)
    expect(price.element.value).toBe('12')
    expect(mode.props('config')).toBe(currentConfig)
    wrapper.unmount()
  })

  it('keeps the original price for a draft across page refresh and requires review after a stale write', async () => {
    const backend = mockFetch(channels(6))
    const wrapper = await openView()
    const panel = wrapper.get('[data-testid="price-panel"]')
    const price = panel.get<HTMLInputElement>('tbody input:not([type="checkbox"])')
    await price.setValue('2')
    backend.setChannels(channels(8))
    await wrapper.get('button[prepend-icon="mdi-refresh"]').trigger('click')
    await flushPromises()
    expect(price.element.value).toBe('2')
    backend.failWrites(409)
    const save = panel.get('[data-testid="price-save"]')
    await save.trigger('click')
    await flushPromises()
    expect(backend.writes()).toEqual([{ items: [{
      channelUid: 'physical-chat', keyHash: 'hash-chat', relativePrice: 2, previousRelativePrice: 6,
    }] }])
    expect(save.attributes('disabled')).toBeDefined()
    expect(panel.get('[role="alert"]').text()).toMatch(/已被修改/)
    expect(price.element.value).toBe('2')
    await panel.get('[data-testid="price-refresh"]').trigger('click')
    await flushPromises()
    expect(price.element.value).toBe('8')
    await price.setValue('3')
    backend.failWrites(200)
    await save.trigger('click')
    await flushPromises()
    expect(backend.writes()[1].items[0].previousRelativePrice).toBe(8)
    expect(backend.fetchMock.mock.calls.filter(([url]) => url === '/api/smart-routing/config')).toHaveLength(2)
    wrapper.unmount()
  })

  it('requires a new live read rather than resubmitting when the write succeeded but the readback failed', async () => {
    const backend = mockFetch(channels(6))
    const wrapper = await openView()
    const panel = wrapper.get('[data-testid="price-panel"]')
    const price = panel.get<HTMLInputElement>('tbody input:not([type="checkbox"])')
    await price.setValue('4')
    backend.failReads(500)
    await panel.get('[data-testid="price-save"]').trigger('click')
    await flushPromises()
    expect(backend.writes()).toHaveLength(1)
    expect(panel.get('[role="alert"]').text()).toMatch(/已保存.*无法加载/)
    expect(panel.get('[data-testid="price-save"]').attributes('disabled')).toBeDefined()
    backend.failReads(200)
    await panel.get('[data-testid="price-refresh"]').trigger('click')
    await flushPromises()
    expect(price.element.value).toBe('4')
    expect(panel.get('[data-testid="price-save"]').attributes('disabled')).toBeDefined()
    expect(backend.writes()).toHaveLength(1)
    wrapper.unmount()
  })

  it('shows one editable row for a Key shared by sibling protocols', async () => {
    const data = channels(10)
    const grouped = data.channels[0]
    grouped.channelUid = 'logical-group'
    grouped.protocols.push({ channelUid: 'physical-messages', kind: 'messages', index: 0, status: 'suspended' })
    grouped.keys.push(
      { ...grouped.keys[0], channelUid: 'physical-messages', enabled: false },
      { ...grouped.keys[0], keyHash: 'cheapest', keyMask: 'masked-free', relativePrice: 0 },
      { ...grouped.keys[0], keyHash: 'unset', keyMask: 'masked-unset', relativePrice: undefined },
    )
    const backend = mockFetch(data, { ...routingConfig, killSwitchActive: false, killSwitchForced: false })
    const wrapper = await openView()
    const panel = wrapper.get('[data-testid="price-panel"]')
    expect(panel.text()).toContain(zh['autopilot.priceTable.active'])
    const rows = panel.findAll('tbody tr')
    expect(rows.map(row => row.get('[data-testid="price-rank"]').text())).toEqual(['2', '1', '—'])
    expect(panel.find('[data-testid="price-protocol"]').exists()).toBe(false)
    await panel.get('[data-testid="price-search"]').setValue('MASKED-CHAT')
    expect(panel.findAll('tbody tr')).toHaveLength(1)
    await panel.get('tbody input:not([type="checkbox"])').setValue('5')
    await panel.get('[data-testid="price-save"]').trigger('click')
    await flushPromises()
    expect(backend.writes()).toEqual([{ items: [{
      channelUid: 'physical-chat', keyHash: 'hash-chat', relativePrice: 5, previousRelativePrice: 10,
    }] }])
    wrapper.unmount()
  })

  it('does not choose a legacy protocol price when same-Key values conflict', async () => {
    const data = channels(10)
    const grouped = data.channels[0]
    grouped.keys.push({ ...grouped.keys[0], channelUid: 'physical-messages', relativePrice: 20 })
    const backend = mockFetch(data)
    const wrapper = await openView()
    const panel = wrapper.get('[data-testid="price-panel"]')
    expect(panel.findAll('tbody tr')).toHaveLength(1)
    expect(panel.text()).toContain(zh['autopilot.priceTable.conflictingPrices'])
    expect(panel.get<HTMLInputElement>('tbody input:not([type="checkbox"])').element.value).toBe('')
    await panel.get('tbody input[type="checkbox"]').setValue(true)
    await panel.get('[data-testid="price-batch-clear"]').trigger('click')
    await panel.get('[data-testid="price-save"]').trigger('click')
    await flushPromises()
    expect(backend.writes()).toEqual([{ items: [{
      channelUid: 'physical-chat', keyHash: 'hash-chat', relativePrice: null, previousRelativePrice: 10,
    }] }])
    wrapper.unmount()
  })

  it('stages a common value and clears selected visible keys in one explicit atomic save', async () => {
    const data = channels(0)
    const keys = data.channels[0].keys
    keys.push(
      { ...keys[0], keyHash: 'two', keyMask: 'masked-two', relativePrice: 3 },
      { ...keys[0], keyHash: 'three', keyMask: 'masked-three', relativePrice: 8 },
    )
    const backend = mockFetch(data, { ...routingConfig, killSwitchActive: false, manualOrderEnabled: false })
    const wrapper = await openView()
    const panel = wrapper.get('[data-testid="price-panel"]')
    expect(panel.text()).toContain(zh['autopilot.priceTable.inactive'])
    const rowChecks = () => panel.findAll('tbody input[type="checkbox"]')
    for (const check of rowChecks()) await check.setValue(true)
    const search = panel.get('[data-testid="price-search"]')
    await search.setValue('masked')
    await panel.get('[data-testid="price-batch-value"]').setValue('1.5')
    await panel.get('[data-testid="price-batch-apply"]').trigger('click')
    expect(panel.findAll<HTMLInputElement>('tbody input:not([type="checkbox"])').map(input => input.element.value)).toEqual(['1.5', '1.5', '1.5'])
    await search.setValue('masked-chat')
    await panel.get('[data-testid="price-batch-clear"]').trigger('click')
    await search.setValue('masked-two')
    await panel.get('[data-testid="price-batch-clear"]').trigger('click')
    expect(backend.writes()).toHaveLength(0)
    await panel.get('[data-testid="price-save"]').trigger('click')
    await flushPromises()
    expect(backend.writes()).toEqual([{ items: [
      { channelUid: 'physical-chat', keyHash: 'hash-chat', relativePrice: null, previousRelativePrice: 0 },
      { channelUid: 'physical-chat', keyHash: 'two', relativePrice: null, previousRelativePrice: 3 },
      { channelUid: 'physical-chat', keyHash: 'three', relativePrice: 1.5, previousRelativePrice: 8 },
    ] }])
    await search.setValue('')
    expect(panel.findAll<HTMLInputElement>('tbody input:not([type="checkbox"])').map(input => input.element.value)).toEqual(['', '', '1.5'])
    expect(backend.reads()).toBe(2)
    wrapper.unmount()
  })

  it('blocks negative and nonfinite drafts even when filtered out', async () => {
    const backend = mockFetch(channels(6))
    const wrapper = await openView()
    const price = wrapper.get('tbody input:not([type="checkbox"])')
    const save = wrapper.get('[data-testid="price-save"]')
    for (const invalid of ['-2', 'Infinity', '1e500', 'NaN']) {
      await price.setValue(invalid)
      expect(price.attributes('aria-invalid')).toBe('true')
      expect(save.attributes('disabled')).toBeDefined()
    }
    await wrapper.get('[data-testid="price-search"]').setValue('no results')
    expect(wrapper.findAll('tbody tr')).toHaveLength(0)
    expect(save.attributes('disabled')).toBeDefined()
    await save.trigger('click')
    expect(backend.writes()).toHaveLength(0)
    wrapper.unmount()
  })
})
