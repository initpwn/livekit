// Cortex patch: tests for cortex_quality.go (copied into pkg/rtc by apply.sh).
package rtc

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/livekit/protocol/livekit"

	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
)

type fakeCortexQualityStore struct {
	mu   sync.Mutex
	keys map[string]map[string]string
	ttls map[string]time.Duration
}

func (f *fakeCortexQualityStore) replace(_ context.Context, key string, fields map[string]string, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.keys, key)
	if len(fields) > 0 {
		f.keys[key] = fields
		f.ttls[key] = ttl
	}
	return nil
}

// cortexQualityHarness runs the queue by hand: drain applies what update and closed queued.
type cortexQualityHarness struct {
	c     *cortexQualityLive
	store *fakeCortexQualityStore
	clock time.Time
}

func newCortexQualityHarness(prefixes ...string) *cortexQualityHarness {
	h := &cortexQualityHarness{
		store: &fakeCortexQualityStore{keys: map[string]map[string]string{}, ttls: map[string]time.Duration{}},
		clock: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC),
	}
	h.c = newCortexQualityLive(prefixes, h.store)
	h.c.now = func() time.Time { return h.clock }
	return h
}

// drain applies the queued writes and returns how many there were.
func (h *cortexQualityHarness) drain() int {
	n := 0
	for {
		select {
		case w := <-h.c.queue:
			_ = h.store.replace(context.Background(), w.key, w.fields, cortexQualityTTL)
			n++
		default:
			return n
		}
	}
}

func cq(q livekit.ConnectionQuality, score float32) *livekit.ConnectionQualityInfo {
	return &livekit.ConnectionQualityInfo{Quality: q, Score: score}
}

func TestCortexQualityWritesOnChangeAndRefresh(t *testing.T) {
	h := newCortexQualityHarness("vc_")
	room, key := livekit.RoomID("RM_1"), "cortex:vc:cq:vc_m1"

	h.c.update(room, "vc_m1", map[string]*livekit.ConnectionQualityInfo{
		"u:alice": cq(livekit.ConnectionQuality_EXCELLENT, 4.3),
		"g:guest": cq(livekit.ConnectionQuality_POOR, 2.1),
	})
	if n := h.drain(); n != 1 {
		t.Fatalf("first round: %d writes", n)
	}
	got := h.store.keys[key]
	if len(got) != 2 || h.store.ttls[key] != 30*time.Second {
		t.Fatalf("hash %v ttl %v", got, h.store.ttls[key])
	}
	var v struct {
		Quality string  `json:"quality"`
		Score   float64 `json:"score"`
		At      string  `json:"at"`
	}
	if err := json.Unmarshal([]byte(got["u:alice"]), &v); err != nil || v.Quality != "excellent" || v.Score != 4.3 || v.At != "2026-12-15T10:00:00Z" {
		t.Fatalf("alice %s (%v)", got["u:alice"], err)
	}
	if err := json.Unmarshal([]byte(got["g:guest"]), &v); err != nil || v.Quality != "poor" || v.Score != 2.1 {
		t.Fatalf("guest %s", got["g:guest"])
	}

	// Same ratings (a score that moved does not count) 5 s later: nothing written.
	h.clock = h.clock.Add(5 * time.Second)
	h.c.update(room, "vc_m1", map[string]*livekit.ConnectionQualityInfo{
		"u:alice": cq(livekit.ConnectionQuality_EXCELLENT, 4.2),
		"g:guest": cq(livekit.ConnectionQuality_POOR, 2.0),
	})
	if n := h.drain(); n != 0 {
		t.Fatalf("unchanged: %d writes", n)
	}
	// A rating changed.
	h.clock = h.clock.Add(5 * time.Second)
	h.c.update(room, "vc_m1", map[string]*livekit.ConnectionQualityInfo{
		"u:alice": cq(livekit.ConnectionQuality_EXCELLENT, 4.2),
		"g:guest": cq(livekit.ConnectionQuality_LOST, 0),
	})
	if n := h.drain(); n != 1 || !jsonHas(h.store.keys[key]["g:guest"], "lost") {
		t.Fatalf("changed: %d writes, %v", n, h.store.keys[key])
	}
	// 15 s after the last write: rewritten even without a change.
	h.clock = h.clock.Add(10 * time.Second)
	h.c.update(room, "vc_m1", map[string]*livekit.ConnectionQualityInfo{
		"u:alice": cq(livekit.ConnectionQuality_EXCELLENT, 4.2),
		"g:guest": cq(livekit.ConnectionQuality_LOST, 0),
	})
	if n := h.drain(); n != 0 {
		t.Fatalf("10 s: %d writes", n)
	}
	h.clock = h.clock.Add(5 * time.Second)
	h.c.update(room, "vc_m1", map[string]*livekit.ConnectionQualityInfo{
		"u:alice": cq(livekit.ConnectionQuality_EXCELLENT, 4.2),
		"g:guest": cq(livekit.ConnectionQuality_LOST, 0),
	})
	if n := h.drain(); n != 1 {
		t.Fatalf("refresh: %d writes", n)
	}
	// Someone left: the hash is rewritten without them.
	h.clock = h.clock.Add(5 * time.Second)
	h.c.update(room, "vc_m1", map[string]*livekit.ConnectionQualityInfo{"u:alice": cq(livekit.ConnectionQuality_EXCELLENT, 4.2)})
	if n := h.drain(); n != 1 || len(h.store.keys[key]) != 1 {
		t.Fatalf("left: %d writes, %v", n, h.store.keys[key])
	}
	// Nobody ACTIVE: deleted once, then nothing.
	h.clock = h.clock.Add(5 * time.Second)
	h.c.update(room, "vc_m1", nil)
	if n := h.drain(); n != 1 || h.store.keys[key] != nil {
		t.Fatalf("empty: %d writes, %v", n, h.store.keys[key])
	}
	h.clock = h.clock.Add(20 * time.Second)
	h.c.update(room, "vc_m1", nil)
	if n := h.drain(); n != 0 {
		t.Fatalf("still empty: %d writes", n)
	}
}

func jsonHas(raw, quality string) bool {
	var v struct {
		Quality string `json:"quality"`
	}
	return json.Unmarshal([]byte(raw), &v) == nil && v.Quality == quality
}

func TestCortexQualityRoomCloseDeletes(t *testing.T) {
	h := newCortexQualityHarness("vc_")
	h.c.update("RM_1", "vc_m1", map[string]*livekit.ConnectionQualityInfo{"u:alice": cq(livekit.ConnectionQuality_GOOD, 3.9)})
	h.drain()
	h.c.closed("RM_1", "vc_m1")
	if n := h.drain(); n != 1 || len(h.store.keys) != 0 || len(h.c.rooms) != 0 {
		t.Fatalf("close: %d writes, keys %v, rooms %d", n, h.store.keys, len(h.c.rooms))
	}
}

// A full queue drops the write without blocking, and the next round tries again.
func TestCortexQualityDropsWhenTheQueueIsFull(t *testing.T) {
	h := newCortexQualityHarness("vc_")
	h.c.queue = make(chan cortexQualityWrite) // no room at all
	done := make(chan struct{})
	go func() {
		h.c.update("RM_1", "vc_m1", map[string]*livekit.ConnectionQualityInfo{"u:alice": cq(livekit.ConnectionQuality_GOOD, 3.9)})
		h.c.closed("RM_2", "vc_m2")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("update blocked on a full queue")
	}
	if st := h.c.rooms["RM_1"]; st == nil || !st.wrote.IsZero() {
		t.Fatalf("a dropped write must not count as written: %+v", st)
	}
	h.c.queue = make(chan cortexQualityWrite, 4)
	h.clock = h.clock.Add(5 * time.Second)
	h.c.update("RM_1", "vc_m1", map[string]*livekit.ConnectionQualityInfo{"u:alice": cq(livekit.ConnectionQuality_GOOD, 3.9)})
	if n := h.drain(); n != 1 {
		t.Fatalf("retry: %d writes", n)
	}
}

func TestCortexQualityForgetsSilentRooms(t *testing.T) {
	h := newCortexQualityHarness("vc_")
	h.c.update("RM_1", "vc_m1", map[string]*livekit.ConnectionQualityInfo{"u:alice": cq(livekit.ConnectionQuality_GOOD, 3.9)})
	h.clock = h.clock.Add(11 * time.Minute)
	h.c.update("RM_2", "vc_m2", nil)
	if _, ok := h.c.rooms["RM_1"]; ok || len(h.c.rooms) != 1 {
		t.Fatalf("rooms %v", h.c.rooms)
	}
}

func TestCortexQualityByIdentity(t *testing.T) {
	alice, bob := &typesfakes.FakeLocalParticipant{}, &typesfakes.FakeLocalParticipant{}
	alice.IDReturns("PA_a")
	alice.IdentityReturns("u:alice")
	bob.IDReturns("PA_b")
	bob.IdentityReturns("u:bob")
	got := cortexQualityByIdentity([]types.LocalParticipant{alice, bob}, map[livekit.ParticipantID]*livekit.ConnectionQualityInfo{
		"PA_a": cq(livekit.ConnectionQuality_GOOD, 3.5), // bob is not ACTIVE: no entry
	})
	if len(got) != 1 || got["u:alice"].Score != 3.5 {
		t.Fatalf("%v", got)
	}
}

func TestCortexQualityFromEnv(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	if c, err := cortexQualityLiveFromEnv(env(nil)); c != nil || err != nil {
		t.Fatalf("unset: %v %v", c, err)
	}
	if _, err := cortexQualityLiveFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "http://nope"})); err == nil {
		t.Fatal("a bad URL is an error")
	}
	c, err := cortexQualityLiveFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "redis://127.0.0.1:6379/0"}))
	if err != nil || len(c.prefixes) != 1 || c.prefixes[0] != "vc_" || !c.matches("vc_x") || c.matches("other") {
		t.Fatalf("default prefixes: %v %v", c, err)
	}
	c, _ = cortexQualityLiveFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "redis://127.0.0.1:6379/0", cortexQualityPrefixesEnv: " a_, b_ ,"}))
	if len(c.prefixes) != 2 || !c.matches("b_1") || c.matches("vc_1") {
		t.Fatalf("prefixes %v", c.prefixes)
	}
}

// keepCortexQualityState puts the feature's globals back as they were when the test ends.
func keepCortexQualityState(t *testing.T) {
	t.Helper()
	cortexQualitySetup.Lock()
	prev, prevEnv := cortexLiveQuality.Load(), cortexQualityEnvSet
	cortexLiveQuality.Store(nil)
	cortexQualityEnvSet = false
	cortexQualitySetup.Unlock()
	t.Cleanup(func() {
		cortexQualitySetup.Lock()
		cortexLiveQuality.Store(prev)
		cortexQualityEnvSet = prevEnv
		cortexQualitySetup.Unlock()
	})
}

// No client is ever connected in these tests: go-redis connects on the first command only, and
// nothing is queued.
func testRedisClient() redis.UniversalClient {
	return redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
}

func cortexQualityClient(t *testing.T) redis.UniversalClient {
	t.Helper()
	c := cortexLiveQuality.Load()
	if c == nil {
		t.Fatal("feature off")
	}
	return c.store.(*redisCortexQualityStore).rc
}

func TestCortexQualityRedisSource(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	t.Run("env set: env client, LiveKit's ignored", func(t *testing.T) {
		keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "redis://127.0.0.1:1/0"}))
		fromEnv := cortexQualityClient(t)
		if cortexQualityAdopt(testRedisClient(), env(nil)) || cortexQualityClient(t) != fromEnv {
			t.Fatal("LiveKit's client replaced the env one")
		}
	})

	t.Run("env set but invalid: off, LiveKit's ignored", func(t *testing.T) {
		keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "http://nope"}))
		if cortexQualityAdopt(testRedisClient(), env(nil)) || cortexLiveQuality.Load() != nil {
			t.Fatal("on with an invalid env URL")
		}
	})

	t.Run("env unset: LiveKit's client", func(t *testing.T) {
		keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(nil))
		rc := testRedisClient()
		if !cortexQualityAdopt(rc, env(map[string]string{cortexQualityPrefixesEnv: "x_"})) || cortexQualityClient(t) != rc {
			t.Fatal("LiveKit's client not used")
		}
		if c := cortexLiveQuality.Load(); !c.matches("x_1") || c.matches("vc_1") {
			t.Fatalf("prefixes %v", c.prefixes)
		}
		if cortexQualityAdopt(testRedisClient(), env(nil)) || cortexQualityClient(t) != rc {
			t.Fatal("a second client replaced the first")
		}
	})

	t.Run("neither: off", func(t *testing.T) {
		keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(nil))
		if cortexQualityAdopt(nil, env(nil)) || cortexLiveQuality.Load() != nil {
			t.Fatal("on without any Redis")
		}
		cortexQualityTick(nil, nil, nil) // off: no-op
		cortexQualityRoomClosed(nil)
	})

	t.Run("client arrives late: off, then on", func(t *testing.T) {
		keepCortexQualityState(t)
		cortexQualityStartFromEnv(env(nil))
		cortexQualityAdopt(nil, env(nil)) // LiveKit had none at first
		if cortexLiveQuality.Load() != nil {
			t.Fatal("on before a client")
		}
		rc := testRedisClient()
		if !cortexQualityAdopt(rc, env(nil)) || cortexQualityClient(t) != rc {
			t.Fatal("not on after the client arrived")
		}
	})
}
