// Cortex patch: tests for cortex_media.go (copied into pkg/telemetry by apply.sh).
package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/redis/go-redis/v9"
)

func ptr[T any](v T) *T { return &v }

// fakeHistSeries is one label value of a histogram: cumulative counts per bound, then the total.
type fakeHistSeries struct {
	cum []uint64
	sum float64
}

func fakeHistFamily(name, nodeID string, bounds []float64, series ...fakeHistSeries) *dto.MetricFamily {
	mf := &dto.MetricFamily{Name: ptr(name), Type: dto.MetricType_HISTOGRAM.Enum()}
	for i, s := range series {
		h := &dto.Histogram{SampleCount: ptr(s.cum[len(s.cum)-1]), SampleSum: ptr(s.sum)}
		for j, b := range bounds {
			h.Bucket = append(h.Bucket, &dto.Bucket{UpperBound: ptr(b), CumulativeCount: ptr(s.cum[j])})
		}
		mf.Metric = append(mf.Metric, &dto.Metric{Histogram: h, Label: []*dto.LabelPair{
			{Name: ptr("node_id"), Value: ptr(nodeID)}, {Name: ptr("direction"), Value: ptr(fmt.Sprint("d", i))}}})
	}
	return mf
}

func fakeGaugeFamily(name, nodeID string, values ...float64) *dto.MetricFamily {
	mf := &dto.MetricFamily{Name: ptr(name), Type: dto.MetricType_GAUGE.Enum()}
	for _, v := range values {
		mf.Metric = append(mf.Metric, &dto.Metric{Gauge: &dto.Gauge{Value: ptr(v)},
			Label: []*dto.LabelPair{{Name: ptr("node_id"), Value: ptr(nodeID)}}})
	}
	return mf
}

type fakeMediaStore struct {
	writes   []cortexMediaReport
	removed  []string
	deadline time.Duration
}

func (f *fakeMediaStore) remove(_ context.Context, nodeID string) error {
	f.removed = append(f.removed, nodeID)
	return nil
}

func (f *fakeMediaStore) publish(ctx context.Context, nodeID string, _ time.Time, payload []byte) error {
	var r cortexMediaReport
	if err := json.Unmarshal(payload, &r); err != nil {
		return err
	}
	if r.NodeID != nodeID {
		return fmt.Errorf("node %q in a write for %q", r.NodeID, nodeID)
	}
	if d, ok := ctx.Deadline(); ok {
		f.deadline = time.Until(d)
	}
	f.writes = append(f.writes, r)
	return nil
}

// mediaHarness drives the publisher with a fake gatherer whose RTT histogram grows by 1 sample
// in the 50 ms bucket and 1 above every bound per tick (two label values), and a fake clock.
type mediaHarness struct {
	p     *cortexMediaPublisher
	store *fakeMediaStore
	clock time.Time
	ticks uint64
}

var rttBounds = []float64{50, 100, 250}

func newMediaHarness() *mediaHarness {
	h := &mediaHarness{store: &fakeMediaStore{}, clock: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)}
	g := promclient.GathererFunc(func() ([]*dto.MetricFamily, error) {
		n := h.ticks
		return []*dto.MetricFamily{
			fakeGaugeFamily("livekit_room_total", "ND_1", 3),
			fakeGaugeFamily("livekit_participant_total", "ND_1", 7),
			// label value d0: n samples at 40 ms; d1: n samples at 400 ms
			fakeHistFamily("livekit_rtt_ms", "ND_1", rttBounds,
				fakeHistSeries{cum: []uint64{n, n, n, n}, sum: 40 * float64(n)},
				fakeHistSeries{cum: []uint64{0, 0, 0, n}, sum: 400 * float64(n)}),
			// no samples ever: left out
			fakeHistFamily("livekit_jitter_us", "ND_1", []float64{1000}, fakeHistSeries{cum: []uint64{0, 0}}),
			// a counter of a name we read is not taken for a histogram
			{Name: ptr("livekit_quality_score"), Type: dto.MetricType_COUNTER.Enum()},
		}, nil
	})
	h.p = newCortexMediaPublisher(g, h.store)
	h.p.now = func() time.Time { return h.clock }
	return h
}

// step moves the clock by one tick, adds that tick's samples and publishes.
func (h *mediaHarness) step() cortexMediaReport {
	h.clock = h.clock.Add(cortexMediaEvery)
	h.ticks++
	h.p.tick()
	return h.store.writes[len(h.store.writes)-1]
}

func TestCortexMediaWindowDeltas(t *testing.T) {
	h := newMediaHarness()
	h.p.tick() // first snapshot (no samples yet): an empty window
	first := h.store.writes[0]
	if first.NodeID != "ND_1" || first.WindowSeconds != 0 || len(first.Histograms) != 0 || first.Rooms != 3 || first.Participants != 7 {
		t.Fatalf("first report %+v", first)
	}
	if h.store.deadline <= 0 || h.store.deadline > cortexMediaTimeout {
		t.Fatalf("write deadline %v", h.store.deadline)
	}

	r := h.step() // 15 s later, 1 new sample per label value
	rtt, ok := r.Histograms["rtt_ms"]
	if r.WindowSeconds != 15 || !ok || !slices.Equal(rtt.Counts, []uint64{1, 0, 0, 1}) || rtt.Count != 2 || rtt.Sum != 440 {
		t.Fatalf("after one tick %+v", r)
	}
	if _, ok := r.Histograms["jitter_us"]; ok {
		t.Fatal("a family without samples must be left out")
	}
	if _, ok := r.Histograms["quality_score"]; ok {
		t.Fatal("a non-histogram family must be ignored")
	}

	// Until 5 minutes have passed the window starts at the oldest snapshot.
	for i := 0; i < 18; i++ {
		r = h.step()
	}
	if r.WindowSeconds != 285 || r.Histograms["rtt_ms"].Count != 2*19 {
		t.Fatalf("after 285 s: window %d, %+v", r.WindowSeconds, r.Histograms["rtt_ms"])
	}
	// From then on it is 5 minutes: 20 ticks of 2 samples.
	for i := 0; i < 30; i++ {
		r = h.step()
		if r.WindowSeconds != 300 || r.Histograms["rtt_ms"].Count != 40 || !slices.Equal(r.Histograms["rtt_ms"].Counts, []uint64{20, 0, 0, 20}) {
			t.Fatalf("tick %d: window %d, %+v", i, r.WindowSeconds, r.Histograms["rtt_ms"])
		}
	}
	// Only 10 minutes of snapshots are kept.
	if len(h.p.snaps) > int(cortexMediaKeep/cortexMediaEvery)+1 {
		t.Fatalf("%d snapshots kept", len(h.p.snaps))
	}
	if got := h.p.snaps[0].at; h.clock.Sub(got) > cortexMediaKeep {
		t.Fatalf("oldest snapshot %v at %v", got, h.clock)
	}

	// Timer jitter: a tick a few ms late or early keeps the window at 5 minutes.
	h.clock = h.clock.Add(-3 * time.Millisecond)
	if r = h.step(); r.WindowSeconds != 300 {
		t.Fatalf("early tick: window %d", r.WindowSeconds)
	}
}

func TestCortexMediaDeltaEdgeCases(t *testing.T) {
	b := []float64{1, 2}
	newest := cortexMediaHist{bounds: b, cum: []uint64{5, 8, 10}, sum: 20}
	// A family new since the base counts from zero.
	if d, ok := cortexMediaDelta(newest, cortexMediaHist{}, true); !ok || !slices.Equal(d.Counts, []uint64{5, 3, 2}) || d.Sum != 20 || d.Count != 10 {
		t.Fatalf("no base %+v", d)
	}
	// A bucket that went down (a label value removed) is not negative.
	base := cortexMediaHist{bounds: b, cum: []uint64{6, 7, 9}, sum: 25}
	if d, ok := cortexMediaDelta(newest, base, true); !ok || !slices.Equal(d.Counts, []uint64{0, 1, 0}) || d.Count != 1 || d.Sum != 0 {
		t.Fatalf("decrease %+v", d)
	}
	// Same counts: no samples.
	if _, ok := cortexMediaDelta(newest, newest, true); ok {
		t.Fatal("no samples in the window")
	}
}

// A real registry's histogram (the shape LiveKit's own metrics have): finite bounds only, the
// +Inf count last, summed over label values.
func TestCortexMediaReadsARealHistogram(t *testing.T) {
	reg := promclient.NewRegistry()
	jitter := promclient.NewHistogramVec(promclient.HistogramOpts{
		Namespace: "livekit", Subsystem: "jitter", Name: "us",
		ConstLabels: promclient.Labels{"node_id": "ND_real", "node_type": "SERVER"},
		Buckets:     []float64{1000, 10000},
	}, []string{"direction"})
	score := promclient.NewHistogram(promclient.HistogramOpts{
		Namespace: "livekit", Subsystem: "quality", Name: "score",
		ConstLabels: promclient.Labels{"node_id": "ND_real", "node_type": "SERVER"},
		Buckets:     []float64{1, 2, 2.5, 3, 3.25, 3.5, 3.75, 4, 4.25, 4.5},
	})
	reg.MustRegister(jitter, score)
	store := &fakeMediaStore{}
	clock := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	p := newCortexMediaPublisher(reg, store)
	p.now = func() time.Time { return clock }
	p.tick()
	jitter.WithLabelValues("incoming").Observe(500)
	jitter.WithLabelValues("outgoing").Observe(5000)
	jitter.WithLabelValues("outgoing").Observe(50000)
	score.Observe(4.5)
	clock = clock.Add(cortexMediaEvery)
	p.tick()
	r := store.writes[len(store.writes)-1]
	j := r.Histograms["jitter_us"]
	if r.NodeID != "ND_real" || !slices.Equal(j.Bounds, []float64{1000, 10000}) || !slices.Equal(j.Counts, []uint64{1, 1, 1}) || j.Sum != 55500 {
		t.Fatalf("jitter %+v (report %+v)", j, r)
	}
	if q := r.Histograms["quality_score"]; len(q.Counts) != 11 || q.Counts[9] != 1 || q.Count != 1 {
		t.Fatalf("quality %+v", q)
	}
	if r.Rooms != 0 || r.Participants != 0 {
		t.Fatalf("no gauges registered %+v", r)
	}
}

func TestCortexMediaJSONShape(t *testing.T) {
	r := cortexMediaReport{
		NodeID: "ND_1", Name: "media-1", At: "2026-12-15T10:00:00Z", WindowSeconds: 300,
		Histograms: map[string]cortexMediaHistogramJSON{
			"rtt_ms": {Bounds: []float64{50, 100}, Counts: []uint64{3, 1, 0}, Sum: 160.5, Count: 4},
		},
		Rooms: 2, Participants: 5,
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"node_id":"ND_1","name":"media-1","at":"2026-12-15T10:00:00Z","window_seconds":300,` +
		`"histograms":{"rtt_ms":{"bounds":[50,100],"counts":[3,1,0],"sum":160.5,"count":4}},"rooms":2,"participants":5}`
	if string(b) != want {
		t.Fatalf("got  %s\nwant %s", b, want)
	}
	// No samples at all: an empty object, never null.
	b, _ = json.Marshal(cortexMediaReport{NodeID: "ND_1", Histograms: map[string]cortexMediaHistogramJSON{}})
	var m map[string]any
	if json.Unmarshal(b, &m) != nil || m["histograms"] == nil {
		t.Fatalf("empty histograms %s", b)
	}
}

func TestCortexMediaNeedsANodeID(t *testing.T) {
	store := &fakeMediaStore{}
	p := newCortexMediaPublisher(promclient.GathererFunc(func() ([]*dto.MetricFamily, error) {
		return []*dto.MetricFamily{fakeGaugeFamily("livekit_room_total", "", 1), fakeGaugeFamily("go_goroutines", "ND_x", 1)}, nil
	}), store)
	p.tick()
	if len(store.writes) != 0 || len(p.snaps) != 0 {
		t.Fatalf("published without a node id: %+v", store.writes)
	}
}

// recordPipeline is a go-redis hook that records pipelined commands instead of sending them.
type recordPipeline struct{ cmds [][]any }

func (r *recordPipeline) DialHook(next redis.DialHook) redis.DialHook { return next }
func (r *recordPipeline) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error { r.cmds = append(r.cmds, cmd.Args()); return nil }
}
func (r *recordPipeline) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		for _, c := range cmds {
			r.cmds = append(r.cmds, c.Args())
		}
		return nil
	}
}

func TestCortexMediaRedisWrites(t *testing.T) {
	rc := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"}) // never dialled: the hook answers
	t.Cleanup(func() { _ = rc.Close() })
	rec := &recordPipeline{}
	rc.AddHook(rec)
	at := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	if err := (&redisCortexMedia{rc: rc}).publish(context.Background(), "ND_1", at, []byte(`{"node_id":"ND_1"}`)); err != nil {
		t.Fatal(err)
	}
	want := []string{
		fmt.Sprint([]any{"set", "cortex:vc:media:ND_1", []byte(`{"node_id":"ND_1"}`), "ex", int64(45)}),
		fmt.Sprint([]any{"zadd", "cortex:vc:media:nodes", float64(at.Unix()), "ND_1"}),
		fmt.Sprint([]any{"publish", "cortex:vc:media", "ND_1"}),
	}
	if len(rec.cmds) != len(want) {
		t.Fatalf("commands %v", rec.cmds)
	}
	for i, c := range rec.cmds {
		if got := fmt.Sprint(c); got != want[i] {
			t.Fatalf("command %d: %s, want %s", i, got, want[i])
		}
	}
}

func TestCortexMediaIsOffWithoutQualityOrWhenTurnedOff(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	if p := cortexMediaFromEnv(env(nil), nil); p != nil {
		t.Fatal("on without connection quality")
	}
	q, err := cortexQualitySinkFromEnv(env(map[string]string{cortexQualityRedisURLEnv: "redis://127.0.0.1:6379/0"}))
	if err != nil {
		t.Fatal(err)
	}
	if p := cortexMediaFromEnv(env(nil), q); p == nil || p.gatherer != promclient.DefaultGatherer {
		t.Fatalf("off with connection quality on: %+v", p)
	}
	if p := cortexMediaFromEnv(env(map[string]string{cortexMediaEnv: " OFF "}), q); p != nil {
		t.Fatal("on with " + cortexMediaEnv + "=off")
	}
	// A sink without a real Redis store (tests) has no client to share.
	if p := cortexMediaFromEnv(env(nil), newCortexQualitySink([]string{"vc_"}, nil)); p != nil {
		t.Fatal("on without a Redis client")
	}
}

func TestCortexMediaReportsItsName(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	host := func() (string, error) { return "lk-host", nil }
	noHost := func() (string, error) { return "", fmt.Errorf("no host name") }
	if n := cortexMediaName(env(map[string]string{cortexMediaNameEnv: " media-1 "}), host); n != "media-1" {
		t.Fatalf("from the environment: %q", n)
	}
	if n := cortexMediaName(env(nil), host); n != "lk-host" {
		t.Fatalf("host name: %q", n)
	}
	if n := cortexMediaName(env(nil), noHost); n != "" {
		t.Fatalf("neither: %q", n)
	}
	h := newMediaHarness()
	h.p.name = "media-1"
	h.p.tick()
	if r := h.store.writes[0]; r.Name != "media-1" || r.NodeID != "ND_1" {
		t.Fatalf("report %+v", r)
	}
}

// A clean shutdown removes the node's report and node set entry once, and nothing is written
// after it.
func TestCortexMediaShutdownRemovesTheNode(t *testing.T) {
	h := newMediaHarness()
	h.p.shutdown() // nothing published yet: nothing to remove
	if len(h.store.removed) != 0 {
		t.Fatalf("removed before publishing: %v", h.store.removed)
	}
	h = newMediaHarness()
	h.p.tick()
	h.p.shutdown()
	h.p.shutdown()
	h.p.tick()
	if len(h.store.writes) != 1 || !slices.Equal(h.store.removed, []string{"ND_1"}) {
		t.Fatalf("writes %d, removed %v", len(h.store.writes), h.store.removed)
	}
}

// run publishes until the shutdown signal, then removes the node and returns.
func TestCortexMediaRunStopsOnASignal(t *testing.T) {
	sig := make(chan os.Signal, 1)
	stopped := false
	old := cortexMediaSignals
	cortexMediaSignals = func() (<-chan os.Signal, func()) { return sig, func() { stopped = true } }
	t.Cleanup(func() { cortexMediaSignals = old })
	h := newMediaHarness()
	done := make(chan struct{})
	go func() {
		h.p.run()
		close(done)
	}()
	sig <- os.Interrupt
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return on the signal")
	}
	if !stopped || len(h.store.writes) != 1 || !slices.Equal(h.store.removed, []string{"ND_1"}) {
		t.Fatalf("stopped %v, writes %d, removed %v", stopped, len(h.store.writes), h.store.removed)
	}
}

func TestCortexMediaRedisRemove(t *testing.T) {
	rc := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"}) // never dialled: the hook answers
	t.Cleanup(func() { _ = rc.Close() })
	rec := &recordPipeline{}
	rc.AddHook(rec)
	if err := (&redisCortexMedia{rc: rc}).remove(context.Background(), "ND_1"); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprint([][]any{{"del", "cortex:vc:media:ND_1"}, {"zrem", "cortex:vc:media:nodes", "ND_1"}, {"publish", "cortex:vc:media", "ND_1"}})
	if got := fmt.Sprint(rec.cmds); got != want {
		t.Fatalf("commands %s, want %s", got, want)
	}
}
