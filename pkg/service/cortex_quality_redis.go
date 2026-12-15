// Cortex patch: connection quality uses LiveKit's own Redis when no URL of its own is set.
//
// This file is copied into pkg/service by deploy/livekit/connection-quality/apply.sh in the
// Cortex repo. Upstream files only get one one-line hook, the same in wire_gen.go and wire.go
// (so that go generate keeps it):
//
//	pkg/service/wire_gen.go  createStore, first line: cortexQualityUseLiveKitRedis(rc)
//
// createStore gets the client createRedisClient built from the redis: section of LiveKit's config
// (nil without one). InitializeServer calls it before it builds the telemetry service and the room
// manager. The live ratings (pkg/rtc) and the history stream and media health (pkg/telemetry) use
// this client when LIVEKIT_CORTEX_QUALITY_REDIS_URL is unset; the env URL wins when it is set.
// The client stays LiveKit's: it is never closed here.
package service

import (
	"github.com/redis/go-redis/v9"

	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/telemetry"
)

// cortexQualityUseLiveKitRedis is the hook in createStore.
func cortexQualityUseLiveKitRedis(rc redis.UniversalClient) {
	if rc == nil {
		return
	}
	rtc.CortexUseLiveKitRedis(rc)
	telemetry.CortexUseLiveKitRedis(rc)
}
