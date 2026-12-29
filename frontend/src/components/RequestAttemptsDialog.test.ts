// @vitest-environment jsdom
import { flushPromises, mount } from '@vue/test-utils'
import { defineComponent } from 'vue'
import { expect, it, vi } from 'vitest'
import vuetify from '../plugins/vuetify'
import RequestAttemptsDialog from './RequestAttemptsDialog.vue'
import type { ChannelLogEntry, RequestAttemptsResponse } from '../services/api-types'

vi.hoisted(() => {
  vi.stubGlobal('CSS', { supports: () => false })
})
vi.mock('../i18n', () => ({ useI18n: () => ({ t: (key: string, params?: { code?: number }) => params?.code ? `${key} ${params.code}` : key }) }))

it('renders the real progress bar and timeline with the app Vuetify plugin', async () => {
  // Keep the real Vuetify controls; bypass only the overlay's DOM positioning and transition.
  const DialogSurface = defineComponent({ template: '<div><slot /></div>' })
  const wrapper = mount(RequestAttemptsDialog, {
    props: { modelValue: true, data: null, loading: true, error: false },
    global: { plugins: [vuetify], stubs: { VDialog: DialogSurface } }
  })
  try {
    expect(wrapper.find('.v-card-text > .v-progress-linear[role="progressbar"]').exists()).toBe(true)
    const attempts = [1, 2].map((attemptSeq): ChannelLogEntry => ({
      requestId: `attempt-${attemptSeq}`, attemptSeq, timestamp: '', model: 'demo', statusCode: 200,
      durationMs: 1, success: false, keyMask: 'masked', baseUrl: '', errorInfo: '', isRetry: attemptSeq > 1,
      status: 'failed', startTime: ''
    }))
    const data: RequestAttemptsResponse = {
      requestCorrelationId: 'logical', attemptCount: 2, retryCount: 1, channelRetryCount: 0,
      complete: true, terminal: true, inProgress: false, expectedAttemptCount: 2,
      finalStatusCode: 200, finalOutcome: 'failed', attempts
    }
    await wrapper.setProps({ loading: false, data })
    await flushPromises()
    expect(wrapper.find('.v-card-text > .v-progress-linear').exists()).toBe(false)
    expect(wrapper.findAll('.v-timeline-item .request-attempt-seq').map(node => node.text())).toEqual(['1', '2'])
    expect(wrapper.text()).toContain('channelLogs.requestChainResult 200')
    expect(wrapper.find('.request-chain-outcome').text()).toBe('channelLogs.requestChainOutcome.failed')
  } finally {
    wrapper.unmount()
  }
})
