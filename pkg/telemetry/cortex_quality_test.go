// Cortex patch: tests for cortex_quality.go (copied into pkg/telemetry by apply.sh).
package telemetry

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/livekit/protocol/livekit"
)

type recordingAnalytics struct {
	NullAnalyticService
	stats, events int
}

func (r *recordingAnalytics) SendStats(context.Context, []*livekit.AnalyticsStat) { r.stats++ }
func (r *recordingAnalytics) SendEvent(context.Context, *livekit.AnalyticsEvent)  { r.events++ }

type cortexQualityHarness struct {
	sink  *cortexQualitySink
	inner *recordingAnalytics
	a     AnalyticsService
	clock time.Time
}

func newCortexQualityHarness() *cortexQualityHarness {
	h := &cortexQualityHarness{inner: &recordingAnalytics{}, clock: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)}
	h.sink = newCortexQualitySink([]string{"vc_"}, nil)
	h.sink.now = func() time.Time { return h.clock }
	h.a = &cortexQualityAnalytics{AnalyticsService: h.inner, sink: h.sink}
	return h
}

func (h *cortexQualityHarness) drain() []cortexQualityEntry {
	var out []cortexQualityEntry
	for {
		select {
		case b := <-h.sink.queue:
			out = append(out, b...)
		default:
			return out
		}
	}
}

func participantEvent(t livekit.AnalyticsEventType, room, sid, identity string) *livekit.AnalyticsEvent {
	return &livekit.AnalyticsEvent{Type: t, Room: &livekit.Room{Name: room}, ParticipantId: sid,
		Participant: &livekit.ParticipantInfo{Sid: sid, Identity: identity}}
}

func stat(room, sid, track string, kind livekit.StreamType, streams ...*livekit.AnalyticsStream) *livekit.AnalyticsStat {
	return &livekit.AnalyticsStat{RoomName: room, ParticipantId: sid, TrackId: track, Kind: kind, Mime: "audio/opus",
		Score: 4.3, MinScore: 3.1, MedianScore: 4.2, TimeStamp: timestamppb.New(time.Date(2026, 12, 15, 9, 59, 30, 0, time.UTC)),
		Streams: streams}
}

func valuesMap(e cortexQualityEntry) map[string]any {
	v := e.values()
	m := map[string]any{}
	for i := 0; i+1 < len(v); i += 2 {
		m[v[i].(string)] = v[i+1]
	}
	return m
}

func TestCortexQualityStatsBecomeStreamEntries(t *testing.T) {
	h := newCortexQualityHarness()
	ctx := context.Background()
	h.a.SendEvent(ctx, participantEvent(livekit.AnalyticsEventType_PARTICIPANT_JOINED, "vc_m1", "PA_a", "u:alice"))
	h.a.SendStats(ctx, []*livekit.AnalyticsStat{
		stat("vc_m1", "PA_a", "TR_1", livekit.StreamType_UPSTREAM,
			&livekit.AnalyticsStream{PrimaryPackets: 100, PacketsLost: 2, Rtt: 40, Jitter: 3000, Nacks: 1, Plis: 0},
			&livekit.AnalyticsStream{PrimaryPackets: 50, PacketsLost: 1, Rtt: 90, Jitter: 1000, Nacks: 2, Plis: 3}),
		stat("vc_m1", "PA_x", "TR_2", livekit.StreamType_DOWNSTREAM), // identity unknown: still written
		stat("other_room", "PA_a", "TR_3", livekit.StreamType_UPSTREAM),
	})
	if h.inner.stats != 1 || h.inner.events != 1 {
		t.Fatalf("the inner service must get every call: %+v", h.inner)
	}
	got := h.drain()
	if len(got) != 2 {
		t.Fatalf("entries %+v", got)
	}
	want := map[string]any{"room": "vc_m1", "participant_sid": "PA_a", "identity": "u:alice", "track": "TR_1", "kind": "upstream",
		"mime": "audio/opus", "at": "2026-12-15T09:59:30Z", "score": "4.3", "min_score": "3.1", "median_score": "4.2",
		"packets": "150", "lost": "3", "rtt_ms": "90", "jitter_us": "3000", "nacks": "3", "plis": "3"}
	m := valuesMap(got[0])
	for k, v := range want {
		if m[k] != v {
			t.Fatalf("%s = %v, want %v (all: %v)", k, m[k], v, m)
		}
	}
	if len(m) != len(want) {
		t.Fatalf("fields %v", m)
	}
	if m := valuesMap(got[1]); m["identity"] != "" || m["kind"] != "downstream" || m["packets"] != "0" {
		t.Fatalf("unknown identity %v", m)
	}
}

// Stats flushed after a participant left still carry its identity for 10 minutes.
func TestCortexQualityKeepsIdentitiesAfterLeaving(t *testing.T) {
	h := newCortexQualityHarness()
	ctx := context.Background()
	h.a.SendEvent(ctx, participantEvent(livekit.AnalyticsEventType_PARTICIPANT_ACTIVE, "vc_m1", "PA_a", "u:alice"))
	h.a.SendEvent(ctx, participantEvent(livekit.AnalyticsEventType_PARTICIPANT_JOINED, "vc_m1", "PA_b", "g:bob"))
	h.a.SendEvent(ctx, participantEvent(livekit.AnalyticsEventType_PARTICIPANT_LEFT, "vc_m1", "PA_a", "u:alice"))
	h.a.SendEvent(ctx, participantEvent(livekit.AnalyticsEventType_PARTICIPANT_CONNECTION_ABORTED, "vc_m1", "PA_b", "g:bob"))
	h.a.SendEvent(ctx, participantEvent(livekit.AnalyticsEventType_PARTICIPANT_JOINED, "other", "PA_c", "u:carol"))
	if len(h.sink.ids) != 2 {
		t.Fatalf("ids %v", h.sink.ids)
	}
	h.clock = h.clock.Add(9 * time.Minute)
	h.a.SendStats(ctx, []*livekit.AnalyticsStat{stat("vc_m1", "PA_a", "TR_1", livekit.StreamType_UPSTREAM)})
	if got := h.drain(); len(got) != 1 || got[0].identity != "u:alice" {
		t.Fatalf("9 min after leaving: %+v", got)
	}
	h.clock = h.clock.Add(2 * time.Minute)
	h.a.SendStats(ctx, []*livekit.AnalyticsStat{stat("vc_m1", "PA_a", "TR_1", livekit.StreamType_UPSTREAM)})
	if got := h.drain(); len(got) != 1 || got[0].identity != "" || len(h.sink.ids) != 0 {
		t.Fatalf("11 min after leaving: %+v, ids %v", got, h.sink.ids)
	}
}

// A full queue drops the flush without blocking the telemetry path.
func TestCortexQualityDropsWhenTheQueueIsFull(t *testing.T) {
	h := newCortexQualityHarness()
	h.sink.queue = make(chan []cortexQualityEntry)
	done := make(chan struct{})
	go func() {
		h.a.SendStats(context.Background(), []*livekit.AnalyticsStat{stat("vc_m1", "PA_a", "TR_1", livekit.StreamType_UPSTREAM)})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("SendStats blocked on a full queue")
	}
	if h.inner.stats != 1 {
		t.Fatal("the inner service must still get the stats")
	}
}

func TestCortexQualitySinkFromEnv(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	if s, err := cortexQualitySinkFromEnv(env(nil)); s != nil || err != nil {
		t.Fatalf("unset: %v %v", s, err)
	}
	if _, err := cortexQualitySinkFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "http://nope"})); err == nil {
		t.Fatal("a bad URL is an error")
	}
	s, err := cortexQualitySinkFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "redis://127.0.0.1:6379/0", cortexQualityPrefixesEnv: "x_"}))
	if err != nil || len(s.prefixes) != 1 || !s.matches("x_1") || s.matches("vc_1") {
		t.Fatalf("prefixes %v %v", s, err)
	}
}

// cortexQualityState resets the feature's globals for one test (and puts them back after it).
// Writers and the media publisher are not started: nothing talks to Redis.
type cortexQualityState struct {
	mediaRuns int
}

func keepCortexQualityState(t *testing.T) *cortexQualityState {
	t.Helper()
	st := &cortexQualityState{}
	cortexQualitySetup.Lock()
	cortexMediaMu.Lock()
	prevSink, prevEnv := cortexQuality.Load(), cortexQualityEnvSet
	prevHooked, prevStarted, prevRun, prevWriter := cortexMediaHooked, cortexMediaStarted, cortexMediaRun, cortexQualityRunWriter
	cortexQuality.Store(nil)
	cortexQualityEnvSet, cortexMediaHooked, cortexMediaStarted = false, false, false
	cortexMediaRun = func(*cortexMediaPublisher) { st.mediaRuns++ }
	cortexQualityRunWriter = func(*cortexQualitySink) {}
	cortexMediaMu.Unlock()
	cortexQualitySetup.Unlock()
	t.Cleanup(func() {
		cortexQualitySetup.Lock()
		cortexMediaMu.Lock()
		cortexQuality.Store(prevSink)
		cortexQualityEnvSet = prevEnv
		cortexMediaHooked, cortexMediaStarted, cortexMediaRun, cortexQualityRunWriter = prevHooked, prevStarted, prevRun, prevWriter
		cortexMediaMu.Unlock()
		cortexQualitySetup.Unlock()
	})
	return st
}

// No client is ever connected in these tests: go-redis connects on the first command only.
func testRedisClient() redis.UniversalClient {
	return redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
}

func cortexQualityClient(t *testing.T) redis.UniversalClient {
	t.Helper()
	s := cortexQuality.Load()
	if s == nil {
		t.Fatal("feature off")
	}
	return s.store.(*redisCortexQualityStream).rc
}

func TestCortexQualityRedisSource(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	ctx := context.Background()
	oneStat := []*livekit.AnalyticsStat{stat("vc_m1", "PA_a", "TR_1", livekit.StreamType_UPSTREAM)}

	t.Run("env set: env client, LiveKit's ignored", func(t *testing.T) {
		st := keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "redis://127.0.0.1:1/0"}))
		fromEnv := cortexQualityClient(t)
		wrapCortexQuality(&recordingAnalytics{})
		CortexUseLiveKitRedis(testRedisClient())
		if cortexQualityClient(t) != fromEnv || st.mediaRuns != 1 {
			t.Fatalf("LiveKit's client replaced the env one, or media started %d times", st.mediaRuns)
		}
	})

	t.Run("env unset: LiveKit's client", func(t *testing.T) {
		st := keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(nil))
		rc := testRedisClient()
		CortexUseLiveKitRedis(rc)
		if cortexQualityClient(t) != rc || st.mediaRuns != 0 {
			t.Fatalf("client not used, or media started (%d) before the hook", st.mediaRuns)
		}
		wrapCortexQuality(&recordingAnalytics{})
		CortexUseLiveKitRedis(testRedisClient())
		if cortexQualityClient(t) != rc || st.mediaRuns != 1 {
			t.Fatalf("second client used, or media started %d times", st.mediaRuns)
		}
	})

	t.Run("neither: off, calls pass through", func(t *testing.T) {
		st := keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(nil))
		CortexUseLiveKitRedis(nil)
		inner := &recordingAnalytics{}
		a := wrapCortexQuality(inner)
		a.SendStats(ctx, oneStat)
		a.SendEvent(ctx, participantEvent(livekit.AnalyticsEventType_PARTICIPANT_JOINED, "vc_m1", "PA_a", "u:alice"))
		if cortexQuality.Load() != nil || inner.stats != 1 || inner.events != 1 || st.mediaRuns != 0 {
			t.Fatalf("off: sink %v inner %+v media %d", cortexQuality.Load(), inner, st.mediaRuns)
		}
		if wrapCortexQuality(nil) != nil {
			t.Fatal("nil analytics must stay nil")
		}
	})

	t.Run("client arrives late: off, then on", func(t *testing.T) {
		st := keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(nil))
		inner := &recordingAnalytics{}
		a := wrapCortexQuality(inner) // the hook runs before any client
		a.SendStats(ctx, oneStat)
		if inner.stats != 1 || st.mediaRuns != 0 {
			t.Fatalf("before: inner %+v media %d", inner, st.mediaRuns)
		}
		CortexUseLiveKitRedis(testRedisClient())
		s := cortexQuality.Load()
		if s == nil || st.mediaRuns != 1 {
			t.Fatalf("after: sink %v media %d", s, st.mediaRuns)
		}
		a.SendStats(ctx, oneStat)
		select {
		case b := <-s.queue:
			if len(b) != 1 || b[0].track != "TR_1" {
				t.Fatalf("batch %+v", b)
			}
		default:
			t.Fatal("stats after the client arrived were not queued")
		}
		if inner.stats != 2 {
			t.Fatalf("inner %+v", inner)
		}
	})
}
