// Cortex patch: tests for singleuse_join.go (copied into pkg/service by apply.sh).
package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

type fakeSingleUseStore struct {
	mu      sync.Mutex
	keys    map[string]string
	sets    map[string]map[string]bool
	failErr error
}

func newFakeSingleUseStore() *fakeSingleUseStore {
	return &fakeSingleUseStore{keys: map[string]string{}, sets: map[string]map[string]bool{}}
}

func (f *fakeSingleUseStore) consume(_ context.Context, key string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return "", false, f.failErr
	}
	v, ok := f.keys[key]
	delete(f.keys, key)
	return v, ok, nil
}

func (f *fakeSingleUseStore) restore(_ context.Context, key, value string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.keys[key]; !ok {
		f.keys[key] = value
	}
	return nil
}

func (f *fakeSingleUseStore) register(_ context.Context, key, value, roomSet string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return f.failErr
	}
	f.keys[key] = value
	if f.sets[roomSet] == nil {
		f.sets[roomSet] = map[string]bool{}
	}
	f.sets[roomSet][key] = true
	return nil
}

func (f *fakeSingleUseStore) has(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.keys[key]
	return ok
}

const testJoinToken = "header.claims.SIG123"

func withGuard(t *testing.T, store *fakeSingleUseStore) {
	t.Helper()
	keepSingleUse(t)
	singleUse.Store(&singleUseGuard{
		prefixes:      []string{"vc_"},
		keyPrefix:     defaultSingleUseKeyPrefix,
		roomSetPrefix: defaultSingleUseRoomSetPrefix,
		store:         store,
	})
}

// keepSingleUse puts the guard back as it was when the test ends.
func keepSingleUse(t *testing.T) {
	t.Helper()
	prev := singleUse.Load()
	t.Cleanup(func() { singleUse.Store(prev) })
}

func joinGrants(room, identity string) *auth.ClaimGrants {
	return &auth.ClaimGrants{Identity: identity, Video: &auth.VideoGrant{RoomJoin: true, Room: room}}
}

func joinRequest(method, target string, grants *auth.ClaimGrants, websocket bool) *http.Request {
	r := httptest.NewRequest(method, target, nil)
	if websocket {
		r.Header.Set("Connection", "Upgrade")
		r.Header.Set("Upgrade", "websocket")
	}
	ctx := WithGrantsExpiry(r.Context(), grants, "key", time.Now().Add(5*time.Minute))
	return r.WithContext(ctx)
}

// run sends one request through the hook; the handler answers with status.
func run(r *http.Request, status int) (code int, reached bool) {
	h := wrapSingleUseJoin(func(w http.ResponseWriter, _ *http.Request) {
		reached = true
		w.WriteHeader(status)
	}, testJoinToken)
	rec := httptest.NewRecorder()
	h(rec, r)
	return rec.Code, reached
}

func TestSingleUseJoinOnce(t *testing.T) {
	store := newFakeSingleUseStore()
	withGuard(t, store)
	key := defaultSingleUseKeyPrefix + "SIG123"
	store.keys[key] = "u:alice"

	code, reached := run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusSwitchingProtocols)
	if !reached || code != http.StatusSwitchingProtocols {
		t.Fatalf("first join: code %d reached %v", code, reached)
	}
	if store.has(key) {
		t.Fatal("record not consumed")
	}
	code, reached = run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusSwitchingProtocols)
	if reached || code != http.StatusUnauthorized {
		t.Fatalf("second join: code %d reached %v", code, reached)
	}
}

func TestSingleUseUnregisteredTokenRefused(t *testing.T) {
	withGuard(t, newFakeSingleUseStore())
	code, reached := run(joinRequest("GET", "/rtc/v1", joinGrants("vc_m1", "u:alice"), true), http.StatusOK)
	if reached || code != http.StatusUnauthorized {
		t.Fatalf("code %d reached %v", code, reached)
	}
}

func TestSingleUseIdentityMismatchRefused(t *testing.T) {
	store := newFakeSingleUseStore()
	withGuard(t, store)
	store.keys[defaultSingleUseKeyPrefix+"SIG123"] = "u:bob"
	code, reached := run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusOK)
	if reached || code != http.StatusUnauthorized {
		t.Fatalf("code %d reached %v", code, reached)
	}
}

func TestSingleUseRestoredAfterFailedJoin(t *testing.T) {
	store := newFakeSingleUseStore()
	withGuard(t, store)
	key := defaultSingleUseKeyPrefix + "SIG123"
	store.keys[key] = "u:alice"

	code, _ := run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusInternalServerError)
	if code != http.StatusInternalServerError || !store.has(key) {
		t.Fatalf("failed join: code %d, restored %v", code, store.has(key))
	}
	code, _ = run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusSwitchingProtocols)
	if code != http.StatusSwitchingProtocols || store.has(key) {
		t.Fatalf("retry: code %d, still stored %v", code, store.has(key))
	}
}

func TestSingleUseNotCheckedFor(t *testing.T) {
	cases := map[string]*http.Request{
		"other room":        joinRequest("GET", "/rtc", joinGrants("call-room", "u:alice"), true),
		"v0 validate":       joinRequest("GET", "/rtc/validate", joinGrants("vc_m1", "u:alice"), false),
		"v1 validate":       joinRequest("GET", "/rtc/v1/validate", joinGrants("vc_m1", "u:alice"), false),
		"not websocket":     joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), false),
		"v0 reconnect":      joinRequest("GET", "/rtc?reconnect=1", joinGrants("vc_m1", "u:alice"), true),
		"v1 reconnect":      joinRequest("GET", "/rtc/v1?join_request="+wrappedJoin(t, true, false), joinGrants("vc_m1", "u:alice"), true),
		"v1 gzip reconnect": joinRequest("GET", "/rtc/v1?join_request="+wrappedJoin(t, true, true), joinGrants("vc_m1", "u:alice"), true),
		"whip patch":        joinRequest("PATCH", "/whip/v1/PA_1", joinGrants("vc_m1", "u:alice"), false),
		"twirp api":         joinRequest("POST", "/twirp/livekit.RoomService/ListRooms", joinGrants("vc_m1", "u:alice"), false),
		"no join grant":     joinRequest("GET", "/rtc", &auth.ClaimGrants{Identity: "u:alice", Video: &auth.VideoGrant{Room: "vc_m1"}}, true),
	}
	for name, r := range cases {
		t.Run(name, func(t *testing.T) {
			store := newFakeSingleUseStore()
			store.failErr = errors.New("store must not be used")
			withGuard(t, store)
			if code, reached := run(r, http.StatusOK); !reached || code != http.StatusOK {
				t.Fatalf("code %d reached %v", code, reached)
			}
		})
	}
}

// A real WebSocket upgrade goes through the hook's response writer (Hijack).
func TestSingleUseRealWebSocketUpgrade(t *testing.T) {
	store := newFakeSingleUseStore()
	withGuard(t, store)
	key := defaultSingleUseKeyPrefix + "SIG123"

	upgrader := websocket.Upgrader{}
	h := func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(WithGrantsExpiry(r.Context(), joinGrants("vc_m1", "u:alice"), "key", time.Now().Add(time.Minute)))
		wrapSingleUseJoin(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return // Upgrade has written the error response
			}
			_ = conn.WriteMessage(websocket.TextMessage, []byte("joined"))
			_ = conn.Close()
		}, testJoinToken)(w, r)
	}
	srv := httptest.NewServer(http.HandlerFunc(h))
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/rtc"

	store.keys[key] = "u:alice"
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("upgrade through the hook failed: %v", err)
	}
	if _, msg, err := conn.ReadMessage(); err != nil || string(msg) != "joined" {
		t.Fatalf("read: %q %v", msg, err)
	}
	_ = conn.Close()
	if store.has(key) {
		t.Fatal("record not consumed by a successful upgrade")
	}

	// an upgrade that fails (unsupported version) gives the token back
	store.keys[key] = "u:alice"
	_, resp, err := websocket.DefaultDialer.Dial(url, http.Header{"Sec-WebSocket-Version": []string{"8"}})
	if err == nil {
		t.Fatal("expected the upgrade to fail")
	}
	if resp != nil {
		_ = resp.Body.Close()
	}
	if !store.has(key) {
		t.Fatal("record not restored after a failed upgrade")
	}
}

func TestSingleUseV1FirstJoinChecked(t *testing.T) {
	withGuard(t, newFakeSingleUseStore())
	r := joinRequest("GET", "/rtc/v1?join_request="+wrappedJoin(t, false, true), joinGrants("vc_m1", "u:alice"), true)
	if code, reached := run(r, http.StatusOK); reached || code != http.StatusUnauthorized {
		t.Fatalf("code %d reached %v", code, reached)
	}
}

func TestSingleUseWHIPCreateChecked(t *testing.T) {
	store := newFakeSingleUseStore()
	withGuard(t, store)
	store.keys[defaultSingleUseKeyPrefix+"SIG123"] = "u:alice"
	if code, reached := run(joinRequest("POST", "/whip/v1", joinGrants("vc_m1", "u:alice"), false), http.StatusCreated); !reached || code != http.StatusCreated {
		t.Fatalf("first create: code %d reached %v", code, reached)
	}
	if code, reached := run(joinRequest("POST", "/whip/v1", joinGrants("vc_m1", "u:alice"), false), http.StatusCreated); reached || code != http.StatusUnauthorized {
		t.Fatalf("second create: code %d reached %v", code, reached)
	}
}

func TestSingleUseStoreDownFailsClosed(t *testing.T) {
	store := newFakeSingleUseStore()
	store.failErr = errors.New("redis down")
	withGuard(t, store)
	if code, reached := run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusOK); reached || code != http.StatusServiceUnavailable {
		t.Fatalf("code %d reached %v", code, reached)
	}
}

func TestSingleUseOffLeavesHandlerUnchanged(t *testing.T) {
	keepSingleUse(t)
	singleUse.Store(nil)
	if code, reached := run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusOK); !reached || code != http.StatusOK {
		t.Fatalf("code %d reached %v", code, reached)
	}
}

func TestSingleUseRefreshRegistered(t *testing.T) {
	store := newFakeSingleUseStore()
	withGuard(t, store)

	if err := registerSingleUseRefresh("a.b.REFRESH", nil, joinGrants("vc_m1", "u:alice"), time.Minute); err != nil {
		t.Fatal(err)
	}
	key := defaultSingleUseKeyPrefix + "REFRESH"
	if store.keys[key] != "u:alice" || !store.sets[defaultSingleUseRoomSetPrefix+"vc_m1"][key] {
		t.Fatalf("refresh token not registered: %v %v", store.keys, store.sets)
	}

	// other rooms and earlier errors are passed through untouched
	if err := registerSingleUseRefresh("a.b.OTHER", nil, joinGrants("call-room", "u:alice"), time.Minute); err != nil || store.has(defaultSingleUseKeyPrefix+"OTHER") {
		t.Fatalf("other room: err %v", err)
	}
	mintErr := errors.New("mint failed")
	if err := registerSingleUseRefresh("", mintErr, joinGrants("vc_m1", "u:alice"), time.Minute); !errors.Is(err, mintErr) {
		t.Fatalf("mint error not passed through: %v", err)
	}

	// a store failure stops the unregistered token from being sent
	store.failErr = errors.New("redis down")
	if err := registerSingleUseRefresh("a.b.FAIL", nil, joinGrants("vc_m1", "u:alice"), time.Minute); err == nil {
		t.Fatal("expected an error when the refresh token cannot be registered")
	}
}

func TestSingleUseGuardFromEnv(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	if g, err := singleUseGuardFromEnv(env(nil)); g != nil || err != nil {
		t.Fatalf("off: %v %v", g, err)
	}
	// No URL: a guard waiting for LiveKit's Redis client (see TestSingleUseLiveKitRedis).
	if g, err := singleUseGuardFromEnv(env(map[string]string{singleUsePrefixesEnv: "vc_"})); err != nil || g == nil || g.store != nil {
		t.Fatalf("missing url: %+v %v", g, err)
	}
	if _, err := singleUseGuardFromEnv(env(map[string]string{singleUsePrefixesEnv: "vc_", singleUseRedisURLEnv: "http://nope"})); err == nil {
		t.Fatal("a bad URL is an error")
	}
	g, err := singleUseGuardFromEnv(env(map[string]string{
		singleUsePrefixesEnv: " vc_ , meet_ ,",
		singleUseRedisURLEnv: "redis://127.0.0.1:6379/0",
	}))
	if err != nil || len(g.prefixes) != 2 || g.prefixes[1] != "meet_" || g.keyPrefix != defaultSingleUseKeyPrefix {
		t.Fatalf("parsed %+v %v", g, err)
	}
}

func wrappedJoin(t *testing.T, reconnect, compress bool) string {
	t.Helper()
	body, err := proto.Marshal(&livekit.JoinRequest{Reconnect: reconnect})
	if err != nil {
		t.Fatal(err)
	}
	w := &livekit.WrappedJoinRequest{JoinRequest: body}
	if compress {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write(body)
		_ = zw.Close()
		w.Compression = livekit.WrappedJoinRequest_GZIP
		w.JoinRequest = buf.Bytes()
	}
	raw, err := proto.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	return base64.URLEncoding.EncodeToString(raw)
}

// No client is ever connected in these tests: go-redis connects on the first command only.
func testRedisClient() redis.UniversalClient {
	return redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
}

func storeClient(t *testing.T) redis.UniversalClient {
	t.Helper()
	g := singleUse.Load()
	if g == nil || g.store == nil {
		t.Fatalf("no store: %+v", g)
	}
	return g.store.(*redisSingleUseStore).rc
}

func TestSingleUseLiveKitRedis(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	setup := func(t *testing.T, m map[string]string) {
		t.Helper()
		keepSingleUse(t)
		g, err := singleUseGuardFromEnv(env(m))
		if err != nil {
			t.Fatal(err)
		}
		singleUse.Store(g)
	}

	t.Run("env URL wins", func(t *testing.T) {
		setup(t, map[string]string{singleUsePrefixesEnv: "vc_", singleUseRedisURLEnv: "redis://127.0.0.1:1/0"})
		fromEnv := storeClient(t)
		if err := singleUseAdoptLiveKitRedis(testRedisClient()); err != nil {
			t.Fatal(err)
		}
		if storeClient(t) != fromEnv {
			t.Fatal("LiveKit's client replaced the env one")
		}
	})

	t.Run("env unset: LiveKit's client", func(t *testing.T) {
		setup(t, map[string]string{singleUsePrefixesEnv: "vc_"})
		// Before the client is known, a matching first join is refused, never let through.
		if code, reached := run(joinRequest("GET", "/rtc", joinGrants("vc_m1", "u:alice"), true), http.StatusOK); reached || code != http.StatusServiceUnavailable {
			t.Fatalf("pending: code %d reached %v", code, reached)
		}
		if err := registerSingleUseRefresh("a.b.C", nil, joinGrants("vc_m1", "u:alice"), time.Minute); !errors.Is(err, errSingleUseUnavailable) {
			t.Fatalf("pending refresh: %v", err)
		}
		rc := testRedisClient()
		if err := singleUseAdoptLiveKitRedis(rc); err != nil {
			t.Fatal(err)
		}
		if storeClient(t) != rc || singleUse.Load().prefixes[0] != "vc_" {
			t.Fatal("LiveKit's client not used")
		}
		// A later call (another client) changes nothing.
		if err := singleUseAdoptLiveKitRedis(testRedisClient()); err != nil || storeClient(t) != rc {
			t.Fatalf("second call: %v", err)
		}
	})

	t.Run("env unset, no LiveKit Redis: refuses to start", func(t *testing.T) {
		setup(t, map[string]string{singleUsePrefixesEnv: "vc_"})
		if err := singleUseAdoptLiveKitRedis(nil); !errors.Is(err, errSingleUseNotConfigured) {
			t.Fatalf("got %v", err)
		}
		defer func() {
			if recover() == nil {
				t.Fatal("the hook must panic")
			}
		}()
		singleUseUseLiveKitRedis(nil)
	})

	t.Run("feature off: nothing either way", func(t *testing.T) {
		setup(t, nil)
		if err := singleUseAdoptLiveKitRedis(nil); err != nil || singleUse.Load() != nil {
			t.Fatalf("nil client: %v", err)
		}
		if err := singleUseAdoptLiveKitRedis(testRedisClient()); err != nil || singleUse.Load() != nil {
			t.Fatalf("client: %v", err)
		}
	})
}
