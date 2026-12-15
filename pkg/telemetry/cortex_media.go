// Cortex patch: media server health to Redis.
//
// This file is copied into pkg/telemetry by deploy/livekit/connection-quality/apply.sh in the
// Cortex repo. It needs no hook of its own: wrapCortexQuality (cortex_quality.go, called from
// NewTelemetryService) starts it once.
//
// Every 15 s the node's own Prometheus metrics are read in process
// (prometheus.DefaultGatherer.Gather(): structured data, no /metrics port needed) and summed over
// their label values. The last 10 minutes of these cumulative snapshots are kept in memory; the
// report holds the 5 minute window: bucket counts of the newest snapshot minus those of the
// youngest snapshot at least 5 minutes old (less half a tick, for timer jitter), or of the oldest
// kept one while the node is younger. Then, with a 2 s timeout, on this file's own goroutine:
//
//	SET cortex:vc:media:<node_id> <json> EX 45
//	ZADD cortex:vc:media:nodes <unix seconds> <node_id>
//	PUBLISH cortex:vc:media <node_id>
//
// LiveKit makes a new random node id at every start, so the report also carries a stable "name"
// (LIVEKIT_CORTEX_NODE_NAME, else the host name): admin-srv keeps only the newest report per name.
// On a clean shutdown (SIGINT or SIGTERM, which LiveKit's own main also handles: Go delivers a
// signal to every channel registered for it) the publisher stops and removes itself:
//
//	DEL cortex:vc:media:<node_id>
//	ZREM cortex:vc:media:nodes <node_id>
//	PUBLISH cortex:vc:media <node_id>
//
// That happens when the signal arrives, so at the start of LiveKit's drain (it waits for the
// participants to leave), not at its end. No hook sees the end of a shutdown without another
// anchor; a node killed outright still ages out, and admin-srv's dedupe by name hides it as soon
// as the restarted node reports.
//
// The JSON (read by admin-srv, see docs/admin-vc-api-contract.md "Media server health"):
//
//	{"node_id":"...","name":"media-1","at":"<RFC 3339>","window_seconds":300,
//	 "histograms":{"rtt_ms":{"bounds":[50,100,...],"counts":[n0,n1,...,n_inf],"sum":0,"count":0},
//	               "jitter_us":{...},"packet_loss_pct":{...},"forward_latency_ns":{...},
//	               "quality_score":{...}},
//	 "rooms":12,"participants":87}
//
// counts are per bucket (not cumulative), the last one is +Inf; a family without samples in the
// window is left out. The families (pkg/telemetry/prometheus):
//
//	livekit_rtt_ms               histogram, ms, per stream (packets.go RecordRTT)
//	livekit_jitter_us            histogram, µs, per stream (packets.go RecordJitter)
//	livekit_packet_loss_percent  histogram, %, per stream (packets.go RecordPacketLoss)
//	livekit_forward_latency_ns   histogram, ns, per forwarded packet (packets.go, only while
//	                             rtc.forward_stats is configured)
//	livekit_quality_score        histogram, MOS-like 1-4.5, per participant (quality.go)
//	livekit_room_total           gauge, rooms on this node now (rooms.go)
//	livekit_participant_total    gauge, participants on this node now (rooms.go)
//
// The node id is the node_id const label every livekit_* family carries.
//
// Configuration (environment, read once at start): on whenever connection quality is on (the same
// Redis client: LIVEKIT_CORTEX_QUALITY_REDIS_URL, or else LiveKit's own), unless
// LIVEKIT_CORTEX_MEDIA_HEALTH=off. It starts once both the hook has run and there is a sink,
// whichever comes last.
package telemetry

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/redis/go-redis/v9"

	"github.com/livekit/protocol/logger"
)

const (
	cortexMediaEnv     = "LIVEKIT_CORTEX_MEDIA_HEALTH"
	cortexMediaNameEnv = "LIVEKIT_CORTEX_NODE_NAME"

	cortexMediaKeyPrefix = "cortex:vc:media:"
	cortexMediaNodesKey  = "cortex:vc:media:nodes"
	cortexMediaChannel   = "cortex:vc:media"

	cortexMediaEvery   = 15 * time.Second
	cortexMediaWindow  = 5 * time.Minute
	cortexMediaKeep    = 10 * time.Minute
	cortexMediaTTL     = 45 * time.Second
	cortexMediaTimeout = 2 * time.Second
	// A failing Redis write is logged at most this often.
	cortexMediaLogEvery = 10 * time.Minute

	cortexMediaRoomsFamily        = "livekit_room_total"
	cortexMediaParticipantsFamily = "livekit_participant_total"
)

// cortexMediaHistograms maps the Prometheus families read to their key in the report.
var cortexMediaHistograms = map[string]string{
	"livekit_rtt_ms":              "rtt_ms",
	"livekit_jitter_us":           "jitter_us",
	"livekit_packet_loss_percent": "packet_loss_pct",
	"livekit_forward_latency_ns":  "forward_latency_ns",
	"livekit_quality_score":       "quality_score",
}

// cortexMediaHist is one family summed over its label values: finite bounds, cumulative counts
// per bound plus the total (the +Inf bucket) last, and the sum of the samples.
type cortexMediaHist struct {
	bounds []float64
	cum    []uint64
	sum    float64
}

type cortexMediaSnapshot struct {
	at    time.Time
	hists map[string]cortexMediaHist
}

type cortexMediaHistogramJSON struct {
	Bounds []float64 `json:"bounds"`
	Counts []uint64  `json:"counts"`
	Sum    float64   `json:"sum"`
	Count  uint64    `json:"count"`
}

type cortexMediaReport struct {
	NodeID        string                              `json:"node_id"`
	Name          string                              `json:"name"`
	At            string                              `json:"at"`
	WindowSeconds int                                 `json:"window_seconds"`
	Histograms    map[string]cortexMediaHistogramJSON `json:"histograms"`
	Rooms         int64                               `json:"rooms"`
	Participants  int64                               `json:"participants"`
}

// cortexMediaStore is the Redis access the publisher needs; tests replace it.
type cortexMediaStore interface {
	publish(ctx context.Context, nodeID string, at time.Time, payload []byte) error
	remove(ctx context.Context, nodeID string) error
}

type cortexMediaPublisher struct {
	gatherer promclient.Gatherer
	store    cortexMediaStore
	now      func() time.Time
	name     string // the node's stable name (LIVEKIT_CORTEX_NODE_NAME, else the host name)

	// mu orders tick and shutdown: after shutdown no tick writes again.
	mu      sync.Mutex
	stopped bool
	lastID  string // the node id last published, removed on shutdown

	// Only the publisher's goroutine (or a test) touches these.
	snaps      []cortexMediaSnapshot
	noNodeID   bool // logged once
	lastFailed time.Time
}

var (
	cortexMediaMu      sync.Mutex
	cortexMediaHooked  bool // wrapCortexQuality (the hook in NewTelemetryService) has run
	cortexMediaStarted bool
	// cortexMediaRun runs the publisher; tests replace it.
	cortexMediaRun = func(p *cortexMediaPublisher) { go p.run() }
)

// startCortexMedia starts the publisher once, when the hook has run (fromHook: this is the hook),
// connection quality is on and media health is not turned off. Called by wrapCortexQuality and
// by CortexUseLiveKitRedis, whichever comes last starts it.
func startCortexMedia(fromHook bool) {
	cortexMediaMu.Lock()
	defer cortexMediaMu.Unlock()
	if fromHook {
		cortexMediaHooked = true
	}
	q := cortexQuality.Load()
	if !cortexMediaHooked || cortexMediaStarted || q == nil {
		return
	}
	cortexMediaStarted = true
	p := cortexMediaFromEnv(os.Getenv, q)
	if p == nil {
		return
	}
	cortexMediaRun(p)
	logger.Infow("cortex media health enabled", "key", cortexMediaKeyPrefix+"<node_id>", "channel", cortexMediaChannel)
}

// cortexMediaFromEnv returns nil when the feature is off: no connection quality sink (no Redis
// URL), or LIVEKIT_CORTEX_MEDIA_HEALTH=off. It shares the quality sink's Redis client.
func cortexMediaFromEnv(getenv func(string) string, q *cortexQualitySink) *cortexMediaPublisher {
	if q == nil {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(getenv(cortexMediaEnv))) {
	case "off", "false", "0", "no":
		logger.Infow("cortex media health disabled by " + cortexMediaEnv)
		return nil
	}
	r, ok := q.store.(*redisCortexQualityStream)
	if !ok || r == nil || r.rc == nil {
		return nil
	}
	p := newCortexMediaPublisher(promclient.DefaultGatherer, &redisCortexMedia{rc: r.rc})
	p.name = cortexMediaName(getenv, os.Hostname)
	return p
}

// cortexMediaName is LIVEKIT_CORTEX_NODE_NAME, else the host name ("" when neither is known:
// admin-srv then uses the node id).
func cortexMediaName(getenv func(string) string, hostname func() (string, error)) string {
	if n := strings.TrimSpace(getenv(cortexMediaNameEnv)); n != "" {
		return n
	}
	if h, err := hostname(); err == nil {
		return strings.TrimSpace(h)
	}
	return ""
}

func newCortexMediaPublisher(g promclient.Gatherer, store cortexMediaStore) *cortexMediaPublisher {
	return &cortexMediaPublisher{gatherer: g, store: store, now: time.Now}
}

// cortexMediaSignals is where the publisher learns of a clean shutdown; tests replace it.
var cortexMediaSignals = func() (<-chan os.Signal, func()) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	return ch, func() { signal.Stop(ch) }
}

func (p *cortexMediaPublisher) run() {
	sig, stopSignals := cortexMediaSignals()
	defer stopSignals()
	t := time.NewTicker(cortexMediaEvery)
	defer t.Stop()
	for {
		p.tick()
		select {
		case <-t.C:
		case <-sig:
			p.shutdown()
			return
		}
	}
}

// shutdown stops publishing and removes the node's report and its entry in the node set, so
// admin-srv does not list it as down for the next 10 minutes.
func (p *cortexMediaPublisher) shutdown() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	p.stopped = true
	if p.lastID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), cortexMediaTimeout)
	defer cancel()
	if err := p.store.remove(ctx, p.lastID); err != nil {
		logger.Warnw("cortex media health: remove on shutdown failed", err)
		return
	}
	logger.Infow("cortex media health: removed on shutdown", "node_id", p.lastID)
}

// tick gathers, builds the report and writes it. Never panics out: health is observability only.
func (p *cortexMediaPublisher) tick() {
	defer func() {
		if r := recover(); r != nil {
			logger.Errorw("cortex media health: tick failed", nil, "panic", r)
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	now := p.now()
	rep, ok := p.collect(now)
	if !ok {
		return
	}
	payload, err := json.Marshal(rep)
	if err != nil {
		logger.Errorw("cortex media health: encode", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), cortexMediaTimeout)
	defer cancel()
	p.lastID = rep.NodeID
	if err := p.store.publish(ctx, rep.NodeID, now, payload); err != nil {
		if now.Sub(p.lastFailed) >= cortexMediaLogEvery {
			logger.Warnw("cortex media health: redis write failed", err)
			p.lastFailed = now
		}
	}
}

// collect takes a snapshot and returns the report of the window ending at it (ok false: no node
// id, or nothing could be gathered).
func (p *cortexMediaPublisher) collect(now time.Time) (cortexMediaReport, bool) {
	mfs, err := p.gatherer.Gather()
	if err != nil && len(mfs) == 0 {
		logger.Debugw("cortex media health: gather failed", "error", err)
		return cortexMediaReport{}, false
	}
	// A gather error with families is a partial result: use what came.
	snap := cortexMediaSnapshot{at: now, hists: map[string]cortexMediaHist{}}
	var rooms, participants float64
	nodeID := ""
	for _, mf := range mfs {
		name := mf.GetName()
		if nodeID == "" && strings.HasPrefix(name, "livekit_") {
			nodeID = cortexMediaLabel(mf, "node_id")
		}
		switch name {
		case cortexMediaRoomsFamily:
			rooms = cortexMediaGaugeSum(mf)
		case cortexMediaParticipantsFamily:
			participants = cortexMediaGaugeSum(mf)
		default:
			if key, ok := cortexMediaHistograms[name]; ok && mf.GetType() == dto.MetricType_HISTOGRAM {
				if h, ok := cortexMediaSum(mf); ok {
					snap.hists[key] = h
				}
			}
		}
	}
	if nodeID == "" {
		if !p.noNodeID {
			logger.Infow("cortex media health: no livekit_* metric with a node_id label yet, not publishing")
			p.noNodeID = true
		}
		return cortexMediaReport{}, false
	}

	p.snaps = append(p.snaps, snap)
	cut := 0
	for cut < len(p.snaps)-1 && now.Sub(p.snaps[cut].at) > cortexMediaKeep {
		cut++
	}
	p.snaps = p.snaps[cut:]
	base := p.snaps[0]
	for _, s := range p.snaps[:len(p.snaps)-1] {
		if now.Sub(s.at) < cortexMediaWindow-cortexMediaEvery/2 {
			break
		}
		base = s
	}

	rep := cortexMediaReport{
		NodeID:        nodeID,
		Name:          p.name,
		At:            now.UTC().Format(time.RFC3339),
		WindowSeconds: int(math.Round(now.Sub(base.at).Seconds())),
		Histograms:    map[string]cortexMediaHistogramJSON{},
		Rooms:         int64(math.Round(rooms)),
		Participants:  int64(math.Round(participants)),
	}
	for key, h := range snap.hists {
		if d, ok := cortexMediaDelta(h, base.hists[key], len(p.snaps) > 1); ok {
			rep.Histograms[key] = d
		}
	}
	return rep, true
}

// cortexMediaDelta is newest minus base as per-bucket counts (ok false: no samples in the
// window). A base without the family, or with other bounds, counts as zero; a bucket that went
// down (a label value removed) counts zero rather than negative.
func cortexMediaDelta(newest, base cortexMediaHist, hasBase bool) (cortexMediaHistogramJSON, bool) {
	if !hasBase {
		// The only snapshot is the newest: an empty window.
		return cortexMediaHistogramJSON{}, false
	}
	useBase := len(base.cum) == len(newest.cum) && slices.Equal(base.bounds, newest.bounds)
	cum := make([]uint64, len(newest.cum))
	for i, c := range newest.cum {
		if useBase {
			if c >= base.cum[i] {
				c -= base.cum[i]
			} else {
				c = 0
			}
		}
		if i > 0 && c < cum[i-1] {
			c = cum[i-1]
		}
		cum[i] = c
	}
	total := cum[len(cum)-1]
	if total == 0 {
		return cortexMediaHistogramJSON{}, false
	}
	counts := make([]uint64, len(cum))
	var prev uint64
	for i, c := range cum {
		counts[i] = c - prev
		prev = c
	}
	sum := newest.sum
	if useBase {
		sum = max(0, sum-base.sum)
	}
	return cortexMediaHistogramJSON{Bounds: slices.Clone(newest.bounds), Counts: counts, Sum: sum, Count: total}, true
}

// cortexMediaSum adds up a histogram family's series (label values). In-process histograms list
// only finite buckets; the +Inf count is the sample count.
func cortexMediaSum(mf *dto.MetricFamily) (cortexMediaHist, bool) {
	var out cortexMediaHist
	found := false
	for _, m := range mf.GetMetric() {
		h := m.GetHistogram()
		if h == nil {
			continue
		}
		var bounds []float64
		var cum []uint64
		for _, b := range h.GetBucket() {
			if math.IsInf(b.GetUpperBound(), 1) {
				continue
			}
			bounds = append(bounds, b.GetUpperBound())
			cum = append(cum, b.GetCumulativeCount())
		}
		cum = append(cum, h.GetSampleCount())
		if !found {
			out = cortexMediaHist{bounds: bounds, cum: cum, sum: h.GetSampleSum()}
			found = true
			continue
		}
		if !slices.Equal(bounds, out.bounds) {
			continue // a family has one set of bounds; never seen in practice
		}
		for i := range cum {
			out.cum[i] += cum[i]
		}
		out.sum += h.GetSampleSum()
	}
	return out, found
}

func cortexMediaGaugeSum(mf *dto.MetricFamily) float64 {
	var v float64
	for _, m := range mf.GetMetric() {
		if g := m.GetGauge(); g != nil {
			v += g.GetValue()
		}
	}
	return v
}

func cortexMediaLabel(mf *dto.MetricFamily, name string) string {
	for _, m := range mf.GetMetric() {
		for _, l := range m.GetLabel() {
			if l.GetName() == name && l.GetValue() != "" {
				return l.GetValue()
			}
		}
	}
	return ""
}

type redisCortexMedia struct {
	rc redis.UniversalClient
}

func (r *redisCortexMedia) publish(ctx context.Context, nodeID string, at time.Time, payload []byte) error {
	_, err := r.rc.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, cortexMediaKeyPrefix+nodeID, payload, cortexMediaTTL)
		p.ZAdd(ctx, cortexMediaNodesKey, redis.Z{Score: float64(at.Unix()), Member: nodeID})
		p.Publish(ctx, cortexMediaChannel, nodeID)
		return nil
	})
	return err
}

func (r *redisCortexMedia) remove(ctx context.Context, nodeID string) error {
	_, err := r.rc.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, cortexMediaKeyPrefix+nodeID)
		p.ZRem(ctx, cortexMediaNodesKey, nodeID)
		p.Publish(ctx, cortexMediaChannel, nodeID)
		return nil
	})
	return err
}
