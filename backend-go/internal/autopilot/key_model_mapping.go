package autopilot

import (
	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/scheduler"
)

func keyPinnedModelMatches(upstream *config.UpstreamConfig, ch scheduler.ChannelInfo, source string) bool {
	key := ResolvePinnedAPIKey(upstream, ch.PinnedKeyIdentity)
	target, _ := upstream.ResolveKeyModel(source, key)
	return key != "" && target == ch.ActualModel
}

func (r *SmartRouter) keyMappingEndpointAvailable(upstream *config.UpstreamConfig, key, actual string) bool {
	bound := upstream.BoundBaseURLForKey(key)
	urls := upstream.GetAllBaseURLs()
	if len(urls) == 0 {
		return true
	}
	for _, url := range urls {
		if (bound == "" || url == bound) && ManualTargetAvailable(r.profileStore, upstream.ChannelUID, url, key, actual) {
			return true
		}
	}
	return false
}
