// Cortex patch: single-use join tokens.
//
// This file is copied into pkg/service by deploy/livekit/single-use/apply.sh in the Cortex repo.
// Upstream files only get two one-line hooks:
//
//	pkg/service/auth.go         APIKeyAuthMiddleware.ServeHTTP, before next.ServeHTTP(w, r):
//	                            next = wrapSingleUseJoin(next, authToken)
//	pkg/service/roommanager.go  RoomManager.refreshToken, after jwt, err := token.ToJWT():
//	                            err = registerSingleUseRefresh(jwt, err, grants, validFor)
//
// For rooms whose name starts with one of LIVEKIT_SINGLE_USE_ROOM_PREFIXES, a join (a new
// /rtc or /rtc/v1 WebSocket that is not a reconnect, or a WHIP create) is let through only if
// "<key prefix><token signature>" exists in Redis, and that key is deleted on use. Cortex
// writes the key when it mints a token (livekitutil.MintRegisteredJoinToken). If the join then
// fails with an HTTP error, the key is put back so the client may retry.
//
// Tokens LiveKit refreshes for a connected participant are registered the same way, so a full
// reconnect (a fresh join with the latest token) keeps working.
//
// Reconnects (resume of a participant that is still in the room) are not checked here. LiveKit
// refuses a reconnect for a participant that is not in the room, and built-in token revocation
// (token_revocation.enabled) still applies to them.
//
// Configuration (environment, read once at start):
//
//	LIVEKIT_SINGLE_USE_ROOM_PREFIXES   comma separated, e.g. "vc_". Empty: feature off.
//	LIVEKIT_SINGLE_USE_REDIS_URL       redis://[user:pass@]host:port/db (the Redis Cortex writes to).
//	                                   Required when prefixes are set.
//	LIVEKIT_SINGLE_USE_KEY_PREFIX      default "livekit:join_token:".
//	LIVEKIT_SINGLE_USE_ROOM_SET_PREFIX default "livekit:join_token_room:". Each registered
//	                                   refresh-token key is also added to the set
//	                                   "<prefix><room>", so the token issuer can cancel every
//	                                   unused token of a room at once.
package service

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
)

const (
	singleUsePrefixesEnv      = "LIVEKIT_SINGLE_USE_ROOM_PREFIXES"
	singleUseRedisURLEnv      = "LIVEKIT_SINGLE_USE_REDIS_URL"
	singleUseKeyPrefixEnv     = "LIVEKIT_SINGLE_USE_KEY_PREFIX"
	singleUseRoomSetPrefixEnv = "LIVEKIT_SINGLE_USE_ROOM_SET_PREFIX"

	defaultSingleUseKeyPrefix     = "livekit:join_token:"
	defaultSingleUseRoomSetPrefix = "livekit:join_token_room:"

	singleUseRedisTimeout = 2 * time.Second
	singleUseMinRestore   = time.Second
)

var (
	errJoinTokenUsed          = errors.New("join token already used or cancelled")
	errSingleUseUnavailable   = errors.New("cannot check join token")
	errSingleUseNotConfigured = fmt.Errorf("%s is set but %s is empty", singleUsePrefixesEnv, singleUseRedisURLEnv)
)

// singleUseStore is the Redis access the guard needs; tests replace it.
type singleUseStore interface {
	// consume returns the stored value and deletes the key in one step.
	consume(ctx context.Context, key string) (value string, found bool, err error)
	// restore puts a consumed key back unless it was written again meanwhile.
	restore(ctx context.Context, key, value string, ttl time.Duration) error
	// register stores a key and adds it to roomSet; both expire after ttl at the earliest.
	register(ctx context.Context, key, value, roomSet string, ttl time.Duration) error
}

type singleUseGuard struct {
	prefixes      []string
	keyPrefix     string
	roomSetPrefix string
	store         singleUseStore
}

// singleUse is nil when the feature is off.
var singleUse *singleUseGuard

func init() {
	g, err := singleUseGuardFromEnv(os.Getenv)
	if err != nil {
		// Refuse to start rather than run without the check the operator asked for.
		panic("single-use join tokens: " + err.Error())
	}
	singleUse = g
	if g != nil {
		logger.Infow("single-use join tokens enabled", "roomPrefixes", g.prefixes, "keyPrefix", g.keyPrefix)
	}
}

func singleUseGuardFromEnv(getenv func(string) string) (*singleUseGuard, error) {
	var prefixes []string
	for _, p := range strings.Split(getenv(singleUsePrefixesEnv), ",") {
		if p = strings.TrimSpace(p); p != "" {
			prefixes = append(prefixes, p)
		}
	}
	if len(prefixes) == 0 {
		return nil, nil
	}
	url := strings.TrimSpace(getenv(singleUseRedisURLEnv))
	if url == "" {
		return nil, errSingleUseNotConfigured
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", singleUseRedisURLEnv, err)
	}
	return &singleUseGuard{
		prefixes:      prefixes,
		keyPrefix:     envOr(getenv, singleUseKeyPrefixEnv, defaultSingleUseKeyPrefix),
		roomSetPrefix: envOr(getenv, singleUseRoomSetPrefixEnv, defaultSingleUseRoomSetPrefix),
		store:         &redisSingleUseStore{rc: redis.NewClient(opts)},
	}, nil
}

func envOr(getenv func(string) string, name, def string) string {
	if v := strings.TrimSpace(getenv(name)); v != "" {
		return v
	}
	return def
}

// wrapSingleUseJoin is the hook in APIKeyAuthMiddleware.ServeHTTP. It returns next unchanged
// when the feature is off or the request carries no token.
func wrapSingleUseJoin(next http.HandlerFunc, token string) http.HandlerFunc {
	g := singleUse
	if g == nil || token == "" {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) { g.serve(w, r, token, next) }
}

// registerSingleUseRefresh is the hook in RoomManager.refreshToken. It registers a token LiveKit
// minted for a connected participant. On failure it returns an error so the unregistered token is
// not sent; the client keeps its previous, still registered one.
func registerSingleUseRefresh(jwt string, err error, grants *auth.ClaimGrants, ttl time.Duration) error {
	g := singleUse
	if err != nil || g == nil || grants == nil || grants.Video == nil {
		return err
	}
	return g.register(jwt, grants.Identity, grants.Video.Room, ttl)
}

func (g *singleUseGuard) register(jwt, identity, room string, ttl time.Duration) error {
	if !g.matches(room) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), singleUseRedisTimeout)
	defer cancel()
	if err := g.store.register(ctx, g.keyPrefix+tokenSignature(jwt), identity, g.roomSetPrefix+room, ttl); err != nil {
		logger.Warnw("could not register refreshed join token", err, "room", room, "participant", identity)
		return fmt.Errorf("register refreshed join token: %w", err)
	}
	return nil
}

func (g *singleUseGuard) serve(w http.ResponseWriter, r *http.Request, token string, next http.HandlerFunc) {
	grants := GetGrants(r.Context())
	if !g.applies(r, grants) {
		next(w, r)
		return
	}

	key := g.keyPrefix + tokenSignature(token)
	ctx, cancel := context.WithTimeout(r.Context(), singleUseRedisTimeout)
	value, found, err := g.store.consume(ctx, key)
	cancel()
	if err != nil {
		HandleError(w, r, http.StatusServiceUnavailable, errSingleUseUnavailable, "error", err)
		return
	}
	if !found || (value != "" && value != grants.Identity) {
		HandleError(w, r, http.StatusUnauthorized, errJoinTokenUsed, "room", grants.Video.Room, "participant", grants.Identity)
		return
	}

	rec := &singleUseRecorder{ResponseWriter: w}
	next(rec, r)
	if rec.status < http.StatusBadRequest {
		return
	}
	// The join failed before a session started: give the token back for a retry.
	ttl := singleUseMinRestore
	if expiresAt := GetTokenExpiresAt(r.Context()); !expiresAt.IsZero() {
		ttl = max(time.Until(expiresAt), singleUseMinRestore)
	}
	ctx, cancel = context.WithTimeout(context.Background(), singleUseRedisTimeout)
	defer cancel()
	if err := g.store.restore(ctx, key, value, ttl); err != nil {
		logger.Warnw("could not restore join token after a failed join", err, "room", grants.Video.Room, "participant", grants.Identity)
	}
}

// applies reports whether the request is a first join to a room that needs a single-use token.
func (g *singleUseGuard) applies(r *http.Request, grants *auth.ClaimGrants) bool {
	if grants == nil || grants.Video == nil || !grants.Video.RoomJoin || !g.matches(grants.Video.Room) {
		return false
	}
	switch r.URL.Path {
	case "/rtc", "/rtc/v1":
		// validate paths and non-WebSocket requests never start a session
		return websocket.IsWebSocketUpgrade(r) && !isReconnectRequest(r)
	case cParticipantPath:
		return r.Method == http.MethodPost
	default:
		return false
	}
}

func (g *singleUseGuard) matches(room string) bool {
	for _, p := range g.prefixes {
		if strings.HasPrefix(room, p) {
			return true
		}
	}
	return false
}

// isReconnectRequest reads the reconnect flag the way RTCService.validateInternal does. A join
// request that cannot be decoded counts as a first join; validateInternal then refuses it and the
// token is restored.
func isReconnectRequest(r *http.Request) bool {
	wrapped := r.FormValue("join_request")
	if wrapped == "" {
		return boolValue(r.FormValue("reconnect"))
	}
	raw, err := base64.URLEncoding.DecodeString(wrapped)
	if err != nil {
		return false
	}
	w := &livekit.WrappedJoinRequest{}
	if proto.Unmarshal(raw, w) != nil {
		return false
	}
	body := w.JoinRequest
	if w.Compression == livekit.WrappedJoinRequest_GZIP {
		if body, err = DecompressGzip(body); err != nil {
			return false
		}
	}
	jr := &livekit.JoinRequest{}
	if proto.Unmarshal(body, jr) != nil {
		return false
	}
	return jr.Reconnect
}

// tokenSignature is the part after the last dot, as Cortex's livekitutil.JoinTokenKey uses.
func tokenSignature(token string) string {
	return token[strings.LastIndex(token, ".")+1:]
}

// singleUseRecorder notes the response status and keeps WebSocket upgrades working.
type singleUseRecorder struct {
	http.ResponseWriter
	status int
}

func (s *singleUseRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *singleUseRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

func (s *singleUseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := s.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("response writer does not support hijacking")
	}
	s.status = http.StatusSwitchingProtocols
	return h.Hijack()
}

func (s *singleUseRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *singleUseRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

type redisSingleUseStore struct {
	rc redis.UniversalClient
}

// GET and DEL in one script: works on Redis versions without GETDEL (before 6.2).
var singleUseConsumeScript = redis.NewScript(`
local v = redis.call("GET", KEYS[1])
if v then redis.call("DEL", KEYS[1]) end
return v
`)

var singleUseRegisterScript = redis.NewScript(`
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
redis.call("SADD", KEYS[2], KEYS[1])
if redis.call("PTTL", KEYS[2]) < tonumber(ARGV[2]) then
	redis.call("PEXPIRE", KEYS[2], ARGV[2])
end
return 1
`)

func (s *redisSingleUseStore) consume(ctx context.Context, key string) (string, bool, error) {
	v, err := singleUseConsumeScript.Run(ctx, s.rc, []string{key}).Text()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return v, true, nil
}

func (s *redisSingleUseStore) restore(ctx context.Context, key, value string, ttl time.Duration) error {
	err := s.rc.SetArgs(ctx, key, value, redis.SetArgs{Mode: "NX", TTL: ttl}).Err()
	if errors.Is(err, redis.Nil) {
		return nil // written again meanwhile: keep that value
	}
	return err
}

func (s *redisSingleUseStore) register(ctx context.Context, key, value, roomSet string, ttl time.Duration) error {
	return singleUseRegisterScript.Run(ctx, s.rc, []string{key, roomSet}, value, ttl.Milliseconds()).Err()
}
