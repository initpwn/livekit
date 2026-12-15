// Cortex patch: connection quality history to a Redis stream.
//
// This file is copied into pkg/telemetry by deploy/livekit/connection-quality/apply.sh in the
// Cortex repo. The upstream file only gets one one-line hook:
//
//	pkg/telemetry/telemetryservice.go  NewTelemetryService, before t := &telemetryService{:
//	                                   analytics = wrapCortexQuality(analytics)
//
// The wrapper passes every call on to the analytics service it wraps. Besides, each stats flush
// (every 30 s per participant) becomes one stream entry per track and direction:
//
//	XADD cortex:vc:quality MAXLEN ~ 200000 * room <room name> participant_sid <sid>
//	     identity <identity or ""> track <track sid> kind upstream|downstream mime <mime>
//	     at <RFC 3339> score <avg> min_score <min> median_score <median> packets <n> lost <n>
//	     rtt_ms <max> jitter_us <max> nacks <n> plis <n>
//
// packets, lost, nacks and plis are summed over the track's streams; rtt_ms and jitter_us are
// the largest. A score of 0 means LiveKit had none. The identity comes from this file's own map
// of participant sid -> identity, filled from analytics events (PARTICIPANT_JOINED, _ACTIVE and
// any other event naming both) and kept 10 minutes after PARTICIPANT_LEFT (or
// _CONNECTION_ABORTED), since a participant's last stats are flushed after it leaves. Entries go
// through a bounded queue to one goroutine and are dropped when it is full: the telemetry path
// never waits for Redis.
//
// The hook also starts the media server health publisher (cortex_media.go), which shares this
// file's Redis client.
//
// Configuration (environment, read once at start):
//
//	LIVEKIT_CORTEX_QUALITY_REDIS_URL       redis://[user:pass@]host:port/db. Empty: LiveKit's own
//	                                       Redis client (the redis: section of its config), handed
//	                                       over by CortexUseLiveKitRedis (pkg/service, createStore);
//	                                       without that either, feature off. Set but unparsable:
//	                                       logged, feature off.
//	LIVEKIT_CORTEX_QUALITY_ROOM_PREFIXES   comma separated, default "vc_".
//
// The wrapper is installed even while the feature is off and reads the sink on every call, so the
// feature turns on whenever LiveKit's client arrives. LiveKit's client is never closed here.
package telemetry

import (
	"context"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
)

const (
	cortexQualityRedisURLEnv = "LIVEKIT_CORTEX_QUALITY_REDIS_URL"
	cortexQualityPrefixesEnv = "LIVEKIT_CORTEX_QUALITY_ROOM_PREFIXES"

	defaultCortexQualityPrefixes = "vc_"
	cortexQualityStream          = "cortex:vc:quality"
	cortexQualityStreamMaxLen    = 200000

	cortexQualityQueueSize    = 1024 // batches (one per stats flush of a participant)
	cortexQualityRedisTimeout = 5 * time.Second
	// How long a participant's identity is kept after it left, and after it was last seen at all
	// (its leave event never came).
	cortexQualityKeepAfterLeft = 10 * time.Minute
	cortexQualityKeepUnseen    = time.Hour
	cortexQualityMaxIdentities = 100000
	cortexQualitySweepEvery    = time.Minute
	cortexQualityDropLogging   = time.Minute
)

// cortexQualityEntry is one stream entry, copied out of the stats so the writer shares nothing.
type cortexQualityEntry struct {
	room, sid, identity, track, kind, mime string
	at                                     time.Time
	score, minScore, medianScore           float32
	packets, lost, nacks, plis             uint64
	rttMs, jitterUs                        uint32
}

// cortexQualityStreamStore is the Redis access the writer needs; tests replace it.
type cortexQualityStreamStore interface {
	add(ctx context.Context, entries []cortexQualityEntry) error
}

type cortexQualityIdentity struct {
	identity string
	leftAt   time.Time // zero: still there
	seen     time.Time
}

type cortexQualitySink struct {
	prefixes []string
	store    cortexQualityStreamStore
	queue    chan []cortexQualityEntry
	now      func() time.Time

	mu        sync.Mutex
	ids       map[string]*cortexQualityIdentity // participant sid -> identity
	lastSweep time.Time
	dropped   int
	lastDrop  time.Time
}

var (
	// cortexQuality is nil while the feature is off.
	cortexQuality       atomic.Pointer[cortexQualitySink]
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
	s, err := cortexQualitySinkFromEnv(getenv)
	if err != nil {
		// Quality is observability only: run without it rather than refuse to start.
		logger.Errorw("cortex connection quality history disabled", err)
		return
	}
	if s != nil {
		cortexQualityStart(s, "env")
	}
}

// CortexUseLiveKitRedis hands over LiveKit's own Redis client (nil: LiveKit has none). It turns
// the history stream (and media health) on unless the env URL is set or it is on already.
func CortexUseLiveKitRedis(rc redis.UniversalClient) {
	if cortexQualityAdopt(rc, os.Getenv) {
		startCortexMedia(false)
	}
}

func cortexQualityAdopt(rc redis.UniversalClient, getenv func(string) string) bool {
	if rc == nil {
		return false
	}
	cortexQualitySetup.Lock()
	defer cortexQualitySetup.Unlock()
	if cortexQualityEnvSet || cortexQuality.Load() != nil {
		return false
	}
	cortexQualityStart(newCortexQualitySink(cortexQualityPrefixes(getenv(cortexQualityPrefixesEnv)), &redisCortexQualityStream{rc: rc}), "livekit config")
	return true
}

// cortexQualityRunWriter runs a sink's writer; tests replace it.
var cortexQualityRunWriter = func(s *cortexQualitySink) { go s.writer() }

// cortexQualityStart turns the feature on (cortexQualitySetup held).
func cortexQualityStart(s *cortexQualitySink, source string) {
	cortexQuality.Store(s)
	cortexQualityRunWriter(s)
	logger.Infow("cortex connection quality history enabled", "redis", source, "roomPrefixes", s.prefixes, "stream", cortexQualityStream)
}

func cortexQualitySinkFromEnv(getenv func(string) string) (*cortexQualitySink, error) {
	url := strings.TrimSpace(getenv(cortexQualityRedisURLEnv))
	if url == "" {
		return nil, nil
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cortexQualityRedisURLEnv, err)
	}
	return newCortexQualitySink(cortexQualityPrefixes(getenv(cortexQualityPrefixesEnv)), &redisCortexQualityStream{rc: redis.NewClient(opts)}), nil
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

func newCortexQualitySink(prefixes []string, store cortexQualityStreamStore) *cortexQualitySink {
	return &cortexQualitySink{
		prefixes: prefixes,
		store:    store,
		queue:    make(chan []cortexQualityEntry, cortexQualityQueueSize),
		now:      time.Now,
		ids:      map[string]*cortexQualityIdentity{},
	}
}

// wrapCortexQuality is the hook in NewTelemetryService. It wraps analytics even while the
// feature is off (a nil sink passes every call straight on), so that LiveKit's Redis client may
// still turn it on later. It also starts the media health publisher (cortex_media.go), once,
// when there is a sink.
func wrapCortexQuality(analytics AnalyticsService) AnalyticsService {
	startCortexMedia(true)
	if analytics == nil {
		return analytics
	}
	return &cortexQualityAnalytics{AnalyticsService: analytics}
}

// cortexQualityAnalytics is the wrapped AnalyticsService: the inner one still gets every call.
type cortexQualityAnalytics struct {
	AnalyticsService
	sink *cortexQualitySink // nil: the current cortexQuality (tests set it)
}

func (a *cortexQualityAnalytics) current() *cortexQualitySink {
	if a.sink != nil {
		return a.sink
	}
	return cortexQuality.Load()
}

func (a *cortexQualityAnalytics) SendStats(ctx context.Context, stats []*livekit.AnalyticsStat) {
	if s := a.current(); s != nil {
		s.stats(stats)
	}
	a.AnalyticsService.SendStats(ctx, stats)
}

func (a *cortexQualityAnalytics) SendEvent(ctx context.Context, event *livekit.AnalyticsEvent) {
	if s := a.current(); s != nil {
		s.event(event)
	}
	a.AnalyticsService.SendEvent(ctx, event)
}

func (s *cortexQualitySink) matches(room string) bool {
	for _, p := range s.prefixes {
		if strings.HasPrefix(room, p) {
			return true
		}
	}
	return false
}

// event keeps the participant sid -> identity map.
func (s *cortexQualitySink) event(ev *livekit.AnalyticsEvent) {
	if ev == nil || !s.matches(ev.GetRoom().GetName()) {
		return
	}
	sid := ev.GetParticipant().GetSid()
	if sid == "" {
		sid = ev.GetParticipantId()
	}
	if sid == "" {
		return
	}
	identity := ev.GetParticipant().GetIdentity()
	at := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	known := s.ids[sid]
	switch ev.GetType() {
	case livekit.AnalyticsEventType_PARTICIPANT_LEFT, livekit.AnalyticsEventType_PARTICIPANT_CONNECTION_ABORTED:
		if known != nil {
			known.leftAt, known.seen = at, at
			if identity != "" {
				known.identity = identity
			}
		} else if identity != "" && len(s.ids) < cortexQualityMaxIdentities {
			s.ids[sid] = &cortexQualityIdentity{identity: identity, leftAt: at, seen: at}
		}
	default:
		if identity == "" {
			if known != nil {
				known.seen = at
			}
			return
		}
		if known != nil {
			known.identity, known.seen = identity, at
		} else if len(s.ids) < cortexQualityMaxIdentities {
			s.ids[sid] = &cortexQualityIdentity{identity: identity, seen: at}
		}
	}
}

// stats turns one flush into stream entries and queues them without waiting.
func (s *cortexQualitySink) stats(stats []*livekit.AnalyticsStat) {
	at := s.now()
	var out []cortexQualityEntry
	s.mu.Lock()
	s.sweep(at)
	for _, st := range stats {
		if st == nil || !s.matches(st.RoomName) {
			continue
		}
		e := cortexQualityEntry{
			room:        st.RoomName,
			sid:         st.ParticipantId,
			track:       st.TrackId,
			kind:        cortexQualityKind(st.Kind),
			mime:        st.Mime,
			at:          at,
			score:       st.Score,
			minScore:    st.MinScore,
			medianScore: st.MedianScore,
		}
		if ts := st.GetTimeStamp(); ts != nil {
			e.at = ts.AsTime()
		}
		if known := s.ids[st.ParticipantId]; known != nil {
			e.identity = known.identity
			known.seen = at
		}
		for _, str := range st.Streams {
			if str == nil {
				continue
			}
			e.packets += uint64(str.PrimaryPackets)
			e.lost += uint64(str.PacketsLost)
			e.nacks += uint64(str.Nacks)
			e.plis += uint64(str.Plis)
			e.rttMs = max(e.rttMs, str.Rtt)
			e.jitterUs = max(e.jitterUs, str.Jitter)
		}
		out = append(out, e)
	}
	if len(out) > 0 {
		select {
		case s.queue <- out:
		default:
			s.dropped += len(out)
			if at.Sub(s.lastDrop) >= cortexQualityDropLogging {
				logger.Warnw("cortex connection quality: queue full, stream entries dropped", nil, "dropped", s.dropped)
				s.lastDrop, s.dropped = at, 0
			}
		}
	}
	s.mu.Unlock()
}

// sweep forgets identities 10 minutes after their participant left, or an hour after they were
// last seen (s.mu held); at most once a minute.
func (s *cortexQualitySink) sweep(at time.Time) {
	if at.Sub(s.lastSweep) < cortexQualitySweepEvery {
		return
	}
	s.lastSweep = at
	for sid, id := range s.ids {
		if (!id.leftAt.IsZero() && at.Sub(id.leftAt) > cortexQualityKeepAfterLeft) || at.Sub(id.seen) > cortexQualityKeepUnseen {
			delete(s.ids, sid)
		}
	}
}

func cortexQualityKind(k livekit.StreamType) string {
	if k == livekit.StreamType_DOWNSTREAM {
		return "downstream"
	}
	return "upstream"
}

func (s *cortexQualitySink) writer() {
	for batch := range s.queue {
		ctx, cancel := context.WithTimeout(context.Background(), cortexQualityRedisTimeout)
		if err := s.store.add(ctx, batch); err != nil {
			logger.Debugw("cortex connection quality: redis stream write failed", "error", err, "entries", len(batch))
		}
		cancel()
	}
}

// values is the entry's stream fields, in the documented order.
func (e cortexQualityEntry) values() []any {
	f := func(v float32) string {
		return strconv.FormatFloat(math.Round(float64(v)*100)/100, 'f', -1, 64)
	}
	u := func(v uint64) string { return strconv.FormatUint(v, 10) }
	return []any{
		"room", e.room,
		"participant_sid", e.sid,
		"identity", e.identity,
		"track", e.track,
		"kind", e.kind,
		"mime", e.mime,
		"at", e.at.UTC().Format(time.RFC3339),
		"score", f(e.score),
		"min_score", f(e.minScore),
		"median_score", f(e.medianScore),
		"packets", u(e.packets),
		"lost", u(e.lost),
		"rtt_ms", u(uint64(e.rttMs)),
		"jitter_us", u(uint64(e.jitterUs)),
		"nacks", u(e.nacks),
		"plis", u(e.plis),
	}
}

type redisCortexQualityStream struct {
	rc redis.UniversalClient
}

func (r *redisCortexQualityStream) add(ctx context.Context, entries []cortexQualityEntry) error {
	_, err := r.rc.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, e := range entries {
			p.XAdd(ctx, &redis.XAddArgs{Stream: cortexQualityStream, MaxLen: cortexQualityStreamMaxLen, Approx: true, Values: e.values()})
		}
		return nil
	})
	return err
}
