// Cortex patch: live connection quality to Redis.
//
// This file is copied into pkg/rtc by deploy/livekit/connection-quality/apply.sh in the Cortex
// repo. Upstream files only get two one-line hooks:
//
//	pkg/rtc/room.go  Room.connectionQualityWorker, before "// send an update if there is a change":
//	                 cortexQualityTick(r, participants, nowConnectionInfos)
//	pkg/rtc/room.go  Room.Close, before r.protoProxy.Stop():
//	                 cortexQualityRoomClosed(r)
//
// and pkg/service/cortex_quality_redis.go (hooked into createStore) hands over LiveKit's own Redis
// client through CortexUseLiveKitRedis.
//
// Every connection quality round (connectionquality.UpdateInterval, 5 s) the ratings of a room's
// ACTIVE participants are written to the hash "cortex:vc:cq:<room name>": field = participant
// identity, value = {"quality":"excellent|good|poor|lost","score":4.3,"at":"<RFC 3339>"}. The
// whole hash is rewritten (MULTI: DEL, HSET, EXPIRE 30 s) when a rating changes, someone appears
// or leaves, or 15 s after the last write; it is deleted when nobody ACTIVE is left and when the
// room closes. Writes go through a bounded queue to one goroutine and are dropped when it is
// full: the room's worker never waits for Redis.
//
// Configuration (environment, read once at start):
//
//	LIVEKIT_CORTEX_QUALITY_REDIS_URL       redis://[user:pass@]host:port/db (the Redis Cortex reads).
//	                                       Empty: LiveKit's own Redis client (the redis: section of
//	                                       its config, which must then be the Redis Cortex reads);
//	                                       without that either, feature off. Set but unparsable:
//	                                       logged, feature off.
//	LIVEKIT_CORTEX_QUALITY_ROOM_PREFIXES   comma separated, default "vc_".
//
// The env URL is read in init; LiveKit's client arrives later (InitializeServer builds it before
// the rooms and the telemetry service), and the feature turns on whenever it does. LiveKit's
// client is never closed here.
package rtc

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"

	"github.com/livekit/livekit-server/pkg/rtc/types"
)

const (
	cortexQualityRedisURLEnv = "LIVEKIT_CORTEX_QUALITY_REDIS_URL"
	cortexQualityPrefixesEnv = "LIVEKIT_CORTEX_QUALITY_ROOM_PREFIXES"

	defaultCortexQualityPrefixes = "vc_"
	cortexQualityKeyPrefix       = "cortex:vc:cq:"

	cortexQualityTTL          = 30 * time.Second
	cortexQualityRefresh      = 15 * time.Second
	cortexQualityQueueSize    = 1024
	cortexQualityRedisTimeout = 2 * time.Second
	// A room the worker has not reported for this long is forgotten (its close hook did not run).
	cortexQualityForgetAfter = 10 * time.Minute
	cortexQualitySweepEvery  = time.Minute
	cortexQualityDropLogging = time.Minute
)

// cortexQualityStore is the Redis access the writer needs; tests replace it.
type cortexQualityStore interface {
	// replace makes key hold exactly fields, expiring after ttl; no fields deletes key.
	replace(ctx context.Context, key string, fields map[string]string, ttl time.Duration) error
}

type cortexQualityWrite struct {
	key    string
	fields map[string]string // nil: DEL
}

type cortexQualityRoom struct {
	ratings map[string]livekit.ConnectionQuality // identity -> rating last written
	wrote   time.Time                            // zero: nothing written yet
	seen    time.Time
}

type cortexQualityLive struct {
	prefixes []string
	store    cortexQualityStore
	queue    chan cortexQualityWrite
	now      func() time.Time

	mu        sync.Mutex
	rooms     map[livekit.RoomID]*cortexQualityRoom
	lastSweep time.Time
	dropped   int
	lastDrop  time.Time
}

var (
	// cortexLiveQuality is nil while the feature is off.
	cortexLiveQuality   atomic.Pointer[cortexQualityLive]
	cortexQualitySetup  sync.Mutex
	cortexQualityEnvSet bool // the env URL is set: LiveKit's client is not used
)

func init() {
	cortexQualityStartFromEnv(os.Getenv)
}

func cortexQualityStartFromEnv(getenv func(string) string) {
	cortexQualitySetup.Lock()
	defer cortexQualitySetup.Unlock()
	cortexQualityEnvSet = strings.TrimSpace(getenv(cortexQualityRedisURLEnv)) != ""
	c, err := cortexQualityLiveFromEnv(getenv)
	if err != nil {
		// Quality is observability only: run without it rather than refuse to start.
		logger.Errorw("cortex connection quality disabled", err)
		return
	}
	if c != nil {
		cortexQualityStart(c, "env")
	}
}

// CortexUseLiveKitRedis hands over LiveKit's own Redis client (nil: LiveKit has none). It turns
// the feature on unless the env URL is set or it is on already.
func CortexUseLiveKitRedis(rc redis.UniversalClient) {
	cortexQualityAdopt(rc, os.Getenv)
}

func cortexQualityAdopt(rc redis.UniversalClient, getenv func(string) string) bool {
	if rc == nil {
		return false
	}
	cortexQualitySetup.Lock()
	defer cortexQualitySetup.Unlock()
	if cortexQualityEnvSet || cortexLiveQuality.Load() != nil {
		return false
	}
	cortexQualityStart(newCortexQualityLive(cortexQualityPrefixes(getenv(cortexQualityPrefixesEnv)), &redisCortexQualityStore{rc: rc}), "livekit config")
	return true
}

// cortexQualityStart turns the feature on (cortexQualitySetup held).
func cortexQualityStart(c *cortexQualityLive, source string) {
	cortexLiveQuality.Store(c)
	go c.writer()
	logger.Infow("cortex live connection quality enabled", "redis", source, "roomPrefixes", c.prefixes)
}

func cortexQualityLiveFromEnv(getenv func(string) string) (*cortexQualityLive, error) {
	url := strings.TrimSpace(getenv(cortexQualityRedisURLEnv))
	if url == "" {
		return nil, nil
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cortexQualityRedisURLEnv, err)
	}
	return newCortexQualityLive(cortexQualityPrefixes(getenv(cortexQualityPrefixesEnv)), &redisCortexQualityStore{rc: redis.NewClient(opts)}), nil
}

func cortexQualityPrefixes(v string) []string {
	if strings.TrimSpace(v) == "" {
		v = defaultCortexQualityPrefixes
	}
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func newCortexQualityLive(prefixes []string, store cortexQualityStore) *cortexQualityLive {
	return &cortexQualityLive{
		prefixes: prefixes,
		store:    store,
		queue:    make(chan cortexQualityWrite, cortexQualityQueueSize),
		now:      time.Now,
		rooms:    map[livekit.RoomID]*cortexQualityRoom{},
	}
}

// cortexQualityTick is the hook in Room.connectionQualityWorker, called after nowConnectionInfos
// (ACTIVE participants only) is filled. It never blocks.
func cortexQualityTick(r *Room, participants []types.LocalParticipant, infos map[livekit.ParticipantID]*livekit.ConnectionQualityInfo) {
	c := cortexLiveQuality.Load()
	if c == nil || r == nil || r.IsClosed() {
		return
	}
	name := string(r.Name())
	if !c.matches(name) {
		return
	}
	c.update(r.ID(), name, cortexQualityByIdentity(participants, infos))
}

// cortexQualityRoomClosed is the hook in Room.Close: the room's hash is deleted.
func cortexQualityRoomClosed(r *Room) {
	c := cortexLiveQuality.Load()
	if c == nil || r == nil {
		return
	}
	name := string(r.Name())
	if !c.matches(name) {
		return
	}
	c.closed(r.ID(), name)
}

func cortexQualityByIdentity(participants []types.LocalParticipant, infos map[livekit.ParticipantID]*livekit.ConnectionQualityInfo) map[string]*livekit.ConnectionQualityInfo {
	out := make(map[string]*livekit.ConnectionQualityInfo, len(infos))
	for _, p := range participants {
		if q, ok := infos[p.ID()]; ok && q != nil {
			out[string(p.Identity())] = q
		}
	}
	return out
}

func (c *cortexQualityLive) matches(room string) bool {
	for _, p := range c.prefixes {
		if strings.HasPrefix(room, p) {
			return true
		}
	}
	return false
}

func (c *cortexQualityLive) update(id livekit.RoomID, name string, now map[string]*livekit.ConnectionQualityInfo) {
	at := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweep(at)
	st := c.rooms[id]
	if st == nil {
		st = &cortexQualityRoom{}
		c.rooms[id] = st
	}
	st.seen = at
	if len(now) == 0 && len(st.ratings) == 0 {
		// Nobody ACTIVE, and nothing (or a DEL) written last.
		return
	}
	changed := st.wrote.IsZero() || len(now) != len(st.ratings) || at.Sub(st.wrote) >= cortexQualityRefresh
	if !changed {
		for identity, q := range now {
			if prev, ok := st.ratings[identity]; !ok || prev != q.Quality {
				changed = true
				break
			}
		}
	}
	if !changed {
		return
	}
	w := cortexQualityWrite{key: cortexQualityKeyPrefix + name}
	ratings := make(map[string]livekit.ConnectionQuality, len(now))
	if len(now) > 0 {
		w.fields = make(map[string]string, len(now))
		stamp := at.UTC().Format(time.RFC3339)
		for identity, q := range now {
			b, _ := json.Marshal(cortexQualityValue{
				Quality: strings.ToLower(q.Quality.String()),
				Score:   math.Round(float64(q.Score)*100) / 100,
				At:      stamp,
			})
			w.fields[identity] = string(b)
			ratings[identity] = q.Quality
		}
	}
	if !c.enqueue(w, at) {
		return // st unchanged: the next round tries again
	}
	st.ratings, st.wrote = ratings, at
}

func (c *cortexQualityLive) closed(id livekit.RoomID, name string) {
	at := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.rooms, id)
	c.enqueue(cortexQualityWrite{key: cortexQualityKeyPrefix + name}, at)
}

// sweep forgets rooms the worker stopped reporting (c.mu held), at most once a minute.
func (c *cortexQualityLive) sweep(at time.Time) {
	if at.Sub(c.lastSweep) < cortexQualitySweepEvery {
		return
	}
	c.lastSweep = at
	for id, st := range c.rooms {
		if at.Sub(st.seen) > cortexQualityForgetAfter {
			delete(c.rooms, id)
		}
	}
}

// enqueue hands w to the writer without waiting (c.mu held); false when the queue is full.
func (c *cortexQualityLive) enqueue(w cortexQualityWrite, at time.Time) bool {
	select {
	case c.queue <- w:
		return true
	default:
	}
	c.dropped++
	if at.Sub(c.lastDrop) >= cortexQualityDropLogging {
		logger.Warnw("cortex connection quality: queue full, writes dropped", nil, "dropped", c.dropped)
		c.lastDrop, c.dropped = at, 0
	}
	return false
}

func (c *cortexQualityLive) writer() {
	for w := range c.queue {
		ctx, cancel := context.WithTimeout(context.Background(), cortexQualityRedisTimeout)
		if err := c.store.replace(ctx, w.key, w.fields, cortexQualityTTL); err != nil {
			logger.Debugw("cortex connection quality: redis write failed", "error", err, "key", w.key)
		}
		cancel()
	}
}

type cortexQualityValue struct {
	Quality string  `json:"quality"`
	Score   float64 `json:"score"`
	At      string  `json:"at"`
}

type redisCortexQualityStore struct {
	rc redis.UniversalClient
}

func (s *redisCortexQualityStore) replace(ctx context.Context, key string, fields map[string]string, ttl time.Duration) error {
	if len(fields) == 0 {
		return s.rc.Del(ctx, key).Err()
	}
	_, err := s.rc.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, key)
		p.HSet(ctx, key, fields)
		p.Expire(ctx, key, ttl)
		return nil
	})
	return err
}
