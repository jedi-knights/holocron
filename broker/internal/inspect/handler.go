package inspect

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/proto"
)

// Record-page bounds. The limit is the only user-controlled unbounded
// input on this surface, so it is clamped to a named cap rather than
// trusted: an uncapped limit lets one request ask the broker to read
// and base64-encode an entire partition into memory.
const (
	// DefaultRecordLimit is the page size when ?limit= is absent.
	DefaultRecordLimit = 50
	// MaxRecordLimit caps ?limit=. Requests above it clamp rather
	// than fail, so a client that asks for too much still gets a
	// usable page and can see the applied limit echoed back.
	MaxRecordLimit = 1000
)

// apiPrefix is the version prefix every route carries. The version is
// in the path (not a header) so a client can probe a specific contract
// with a plain curl.
const apiPrefix = "/api/v1"

// Option configures a Handler.
type Option func(*handler)

// WithVerifier installs the credential verifier for the API.
//
// When set, every request's Authorization header is converted to an
// auth.Credential and passed to the verifier — including requests with
// no header at all, which arrive as auth.CredentialNone. This mirrors
// the wire handshake exactly: the verifier, not the transport, decides
// whether an absent credential is acceptable. AnonymousVerifier admits
// it; every other verifier rejects it.
//
// When unset the API runs unauthenticated (anonymous principal, every
// account visible). Callers exposing the API on a network must set it.
func WithVerifier(v auth.TokenVerifier) Option {
	return func(h *handler) { h.verifier = v }
}

// WithAuthorizer installs the authorization policy. Every route is
// gated on auth.ActionAdmin; per-topic routes pass the topic name as
// the resource, so an "admin:orders" scope reaches orders and is
// refused on every other topic.
//
// Defaults to AllowAllAuthorizer, which pairs with the default
// anonymous verifier to keep the unauthenticated deployment shape
// working. Set both together or neither.
func WithAuthorizer(a auth.Authorizer) Option {
	return func(h *handler) { h.authorizer = a }
}

// WithEventStream registers GET /api/v1/events, served by fn behind
// the same authentication and authorization gate as every other route.
//
// The handler lives outside this package because the SSE mechanics
// (subscription lifecycle, keepalives, flushing) belong with the event
// bus, but routing it here means there is exactly one auth gate on the
// API — a second one would be a second thing to get wrong. fn receives
// the authenticated Principal and is responsible for scoping the
// stream to that caller's account.
//
// When unset, /api/v1/events is absent and /health does not advertise
// the "events" capability, so a client hides the live-updates feature
// rather than retrying a route that will never exist.
func WithEventStream(fn func(http.ResponseWriter, *http.Request, auth.Principal)) Option {
	return func(h *handler) { h.eventStream = principalFunc(fn) }
}

// WithLogger installs the logger used for request-level failures.
// Internal error detail is logged here and never put in a response
// body. Defaults to slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(h *handler) { h.log = l }
}

// handler holds the Source and the policy around it. Unexported: the
// constructor returns http.Handler so callers cannot reach past the
// routing and call a bare handler method without its auth gate.
type handler struct {
	src        Source
	verifier   auth.TokenVerifier
	authorizer auth.Authorizer
	log        *slog.Logger
	// eventStream, when non-nil, serves GET /api/v1/events. Nil keeps
	// the route unregistered rather than answering it with an error.
	eventStream principalFunc
}

// NewHandler returns the read-only inspection API rooted at /api/v1.
//
// Every route is registered with an explicit GET method pattern, so
// the stdlib mux answers any other verb with 405 and an unknown path
// with 404 — neither case reaches a handler.
func NewHandler(src Source, opts ...Option) http.Handler {
	h := &handler{
		src:        src,
		verifier:   auth.AnonymousVerifier{},
		authorizer: auth.AllowAllAuthorizer{},
		log:        slog.Default(),
	}
	for _, o := range opts {
		o(h)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+apiPrefix+"/health", h.guard(h.health))
	mux.HandleFunc("GET "+apiPrefix+"/overview", h.guard(h.overview))
	mux.HandleFunc("GET "+apiPrefix+"/topics", h.guard(h.topics))
	mux.HandleFunc("GET "+apiPrefix+"/topics/{topic}", h.guardTopic(h.topicDetail))
	mux.HandleFunc("GET "+apiPrefix+"/topics/{topic}/partitions/{partition}/records", h.guardTopic(h.records))
	mux.HandleFunc("GET "+apiPrefix+"/groups", h.guard(h.groups))
	mux.HandleFunc("GET "+apiPrefix+"/groups/{group}", h.guard(h.groupDetail))
	mux.HandleFunc("GET "+apiPrefix+"/lag", h.guard(h.lag))
	mux.HandleFunc("GET "+apiPrefix+"/clients", h.guard(h.clients))
	if h.eventStream != nil {
		mux.HandleFunc("GET "+apiPrefix+"/events", h.guard(h.eventStream))
	}
	return securityHeaders(mux)
}

// securityHeaders sets the response headers that apply to every route,
// including the error paths, so a handler cannot forget them.
//
// Cache-Control: no-store because every payload is live operational
// state and some of it (records) is message content that must not sit
// in an intermediary cache. nosniff because a base64 payload inside
// JSON should never be content-sniffed into something executable.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

// principalFunc is a route handler that has already been authenticated
// and authorized. Taking the Principal as a parameter (rather than
// re-deriving it) is what keeps account filtering impossible to skip:
// a handler cannot run without one.
type principalFunc func(w http.ResponseWriter, r *http.Request, p auth.Principal)

// guard authenticates, authorizes against the admin action with no
// resource, and calls fn. Used by routes that are not scoped to one
// topic.
func (h *handler) guard(fn principalFunc) http.HandlerFunc {
	return h.guardResource(fn, func(*http.Request) string { return "" })
}

// guardTopic is guard with the {topic} path value as the authorization
// resource, so a topic-scoped admin token is actually scoped.
func (h *handler) guardTopic(fn principalFunc) http.HandlerFunc {
	return h.guardResource(fn, func(r *http.Request) string { return r.PathValue("topic") })
}

// guardResource is the single authentication + authorization gate.
//
// Order is deliberate: authenticate, then authorize, then let the
// handler apply account visibility. Authorizing before visibility
// means an unauthorized caller always sees 403 whether or not the
// resource exists, and an authorized-but-wrong-account caller always
// sees 404 — neither status code becomes an existence oracle for the
// other case.
func (h *handler) guardResource(fn principalFunc, resource func(*http.Request) string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := h.verifier.Verify(credentialFrom(r))
		if err != nil {
			// The verifier's error text can name why a token failed;
			// that is a probing aid, so the client gets a bare 401.
			h.log.Debug("inspect: credential rejected", "path", r.URL.Path, "error", err)
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		if err := h.authorizer.Authorize(p, auth.ActionAdmin, resource(r)); err != nil {
			h.log.Debug("inspect: authorization denied",
				"path", r.URL.Path, "subject", p.Subject, "error", err)
			writeError(w, http.StatusForbidden, "forbidden")
			return
		}
		fn(w, r, p)
	}
}

// credentialFrom converts an Authorization header into an
// auth.Credential. Anything that is not a non-empty bearer token
// becomes CredentialNone, which the configured verifier is then free
// to accept (AnonymousVerifier) or reject (everything else). The
// transport never decides the auth outcome itself.
func credentialFrom(r *http.Request) auth.Credential {
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return auth.Credential{Kind: auth.CredentialNone}
	}
	token := strings.TrimSpace(h[len(prefix):])
	if token == "" {
		return auth.Credential{Kind: auth.CredentialNone}
	}
	return auth.Credential{Kind: auth.CredentialJWT, Bytes: []byte(token)}
}

// --- routes ---

func (h *handler) health(w http.ResponseWriter, _ *http.Request, _ auth.Principal) {
	caps := []string{CapabilityTopics, CapabilityRecords, CapabilityLag}
	if h.src.HasGroupManager() {
		caps = append(caps, CapabilityGroups)
	}
	// A broker that never called Listen has no wire connections to
	// report, so it must not advertise the capability — the client
	// hides the nav item rather than rendering a permanently empty
	// table.
	if h.src.WireListener() {
		caps = append(caps, CapabilityClients)
	}
	if h.eventStream != nil {
		caps = append(caps, CapabilityEvents)
	}
	h.writeJSON(w, Health{
		Status:       "ok",
		NodeID:       h.src.NodeID(),
		IsLeader:     h.src.IsLeader(),
		WireVersion:  proto.StableAPIVersion,
		Capabilities: caps,
	})
}

func (h *handler) overview(w http.ResponseWriter, _ *http.Request, p auth.Principal) {
	topics := h.visibleTopics(p)
	parts := 0
	for _, t := range topics {
		parts += int(t.PartitionCount)
	}
	h.writeJSON(w, Overview{
		TopicCount:        len(topics),
		PartitionCount:    parts,
		IsLeader:          h.src.IsLeader(),
		NodeID:            h.src.NodeID(),
		OpenConnections:   len(h.visibleClients(p)),
		EventsSubscribers: h.src.EventSubscribers(),
		EventsDropped:     h.src.EventsDropped(),
		WireListener:      h.src.WireListener(),
	})
}

func (h *handler) topics(w http.ResponseWriter, _ *http.Request, p auth.Principal) {
	visible := h.visibleTopics(p)
	out := make([]TopicSummary, 0, len(visible))
	for _, cfg := range visible {
		out = append(out, topicSummary(cfg))
	}
	h.writeJSON(w, out)
}

func (h *handler) topicDetail(w http.ResponseWriter, r *http.Request, p auth.Principal) {
	cfg, ok := h.lookupVisibleTopic(w, r, p)
	if !ok {
		return
	}
	parts := make([]PartitionInfo, 0, cfg.PartitionCount)
	for i := int32(0); i < cfg.PartitionCount; i++ {
		hw, err := h.src.HighWater(r.Context(), proto.PartitionRef{Topic: cfg.Name, Index: i})
		if err != nil {
			// The index is within the topic's declared partition
			// count, so this is a genuine storage failure, not a
			// bad request. Reporting 0 would be a lie the client
			// could not detect.
			h.writeSourceError(w, r, err, "read high water")
			return
		}
		parts = append(parts, PartitionInfo{Partition: i, HighWater: hw})
	}
	h.writeJSON(w, TopicDetail{TopicSummary: topicSummary(cfg), PartitionWatermarks: parts})
}

func (h *handler) records(w http.ResponseWriter, r *http.Request, p auth.Principal) {
	partition, err := parseInt32(r.PathValue("partition"))
	if err != nil || partition < 0 {
		writeError(w, http.StatusBadRequest, "partition must be a non-negative integer")
		return
	}
	from, err := parseInt64Query(r, "from", 0)
	if err != nil || from < 0 {
		writeError(w, http.StatusBadRequest, "from must be a non-negative integer")
		return
	}
	limit, err := parseLimit(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "limit must be an integer")
		return
	}

	cfg, ok := h.lookupVisibleTopic(w, r, p)
	if !ok {
		return
	}
	if partition >= cfg.PartitionCount {
		writeError(w, http.StatusBadRequest, "partition out of range for this topic")
		return
	}

	ref := proto.PartitionRef{Topic: cfg.Name, Index: partition}
	hw, err := h.src.HighWater(r.Context(), ref)
	if err != nil {
		h.writeSourceError(w, r, err, "read high water")
		return
	}
	recs, err := h.src.Read(r.Context(), ref, from, limit)
	if err != nil {
		h.writeSourceError(w, r, err, "read records")
		return
	}

	views := make([]RecordView, 0, len(recs))
	for _, rec := range recs {
		views = append(views, recordView(rec))
	}
	h.writeJSON(w, RecordsPage{
		Topic:     cfg.Name,
		Partition: partition,
		HighWater: hw,
		From:      from,
		Limit:     limit,
		Records:   views,
	})
}

func (h *handler) groups(w http.ResponseWriter, _ *http.Request, _ auth.Principal) {
	out := make([]GroupSummaryView, 0)
	if h.src.HasGroupManager() {
		for _, g := range h.src.Groups() {
			out = append(out, GroupSummaryView{
				Name:        g.Name,
				Generation:  g.Generation,
				MemberCount: g.MemberCount,
				Topics:      g.Topics,
			})
		}
	}
	h.writeJSON(w, out)
}

func (h *handler) groupDetail(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	name := r.PathValue("group")
	if !h.src.HasGroupManager() {
		writeError(w, http.StatusNotFound, "group not found")
		return
	}
	details, err := h.src.DescribeGroup(name)
	if err != nil {
		h.writeSourceError(w, r, err, "describe group")
		return
	}

	entries := h.src.GroupOffsets(name)
	offsets := make([]GroupOffsetView, 0, len(entries))
	for _, e := range entries {
		view := GroupOffsetView{Topic: e.Topic, Partition: e.Partition, Committed: e.Offset}
		// A commit can outlive its topic (deleted while the group
		// still holds the offset). Mirror LagSnapshot and report the
		// commit with an unknown watermark rather than failing the
		// whole response for one stale entry.
		if hw, hwErr := h.src.HighWater(r.Context(),
			proto.PartitionRef{Topic: e.Topic, Index: e.Partition}); hwErr == nil {
			view.HighWater = hw
			if lag := hw - e.Offset; lag > 0 {
				view.Lag = lag
			}
		}
		offsets = append(offsets, view)
	}

	members := make([]MemberView, 0, len(details.Members))
	for _, m := range details.Members {
		refs := make([]PartitionRefView, 0, len(m.Partitions))
		for _, part := range m.Partitions {
			refs = append(refs, PartitionRefView{Topic: part.Topic, Partition: part.Index})
		}
		members = append(members, MemberView{MemberID: m.MemberID, Partitions: refs})
	}

	h.writeJSON(w, GroupDetailView{
		Name:       details.Name,
		Generation: details.Generation,
		Topics:     details.Topics,
		Members:    members,
		Offsets:    offsets,
	})
}

func (h *handler) lag(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	samples := h.src.Lag(r.Context())
	out := make([]LagView, 0, len(samples))
	for _, s := range samples {
		out = append(out, LagView{Topic: s.Topic, Partition: s.Partition, Group: s.Group, Lag: s.Lag})
	}
	h.writeJSON(w, out)
}

func (h *handler) clients(w http.ResponseWriter, _ *http.Request, p auth.Principal) {
	h.writeJSON(w, h.visibleClients(p))
}

// --- account filtering ---

// visibleTopics applies tenancy filtering to the registry listing.
// Every topic-reading route goes through this; listing unfiltered
// would make the endpoint a tenancy bypass.
func (h *handler) visibleTopics(p auth.Principal) []proto.TopicConfig {
	all := h.src.Topics()
	out := make([]proto.TopicConfig, 0, len(all))
	for _, cfg := range all {
		if auth.AccountVisible(p.Account, cfg.Account) {
			out = append(out, cfg)
		}
	}
	return out
}

// visibleClients applies tenancy filtering to the connection registry.
// Remote addresses and client IDs are operational intelligence about
// another tenant's deployment, so a tenant sees only its own.
func (h *handler) visibleClients(p auth.Principal) []ClientInfo {
	all := h.src.Clients()
	out := make([]ClientInfo, 0, len(all))
	for _, c := range all {
		if auth.AccountVisible(p.Account, c.Account) {
			out = append(out, c)
		}
	}
	return out
}

// lookupVisibleTopic resolves the {topic} path value, writing the
// response and returning false when it is missing or belongs to
// another account. Both cases answer 404: a tenant must not be able to
// tell "exists but not yours" from "does not exist".
func (h *handler) lookupVisibleTopic(w http.ResponseWriter, r *http.Request, p auth.Principal) (proto.TopicConfig, bool) {
	cfg, err := h.src.Topic(r.PathValue("topic"))
	if err != nil {
		h.writeSourceError(w, r, err, "lookup topic")
		return proto.TopicConfig{}, false
	}
	if !auth.AccountVisible(p.Account, cfg.Account) {
		writeError(w, http.StatusNotFound, "topic not found")
		return proto.TopicConfig{}, false
	}
	return cfg, true
}

// --- responses ---

// writeSourceError maps a Source error to a status code. Only the
// package's own sentinels map to a specific code; anything else is an
// internal failure, logged in full and reported generically.
func (h *handler) writeSourceError(w http.ResponseWriter, r *http.Request, err error, op string) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, ErrUnavailable):
		writeError(w, http.StatusServiceUnavailable, "broker unavailable")
	default:
		h.log.Error("inspect: "+op+" failed", "path", r.URL.Path, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// writeJSON encodes v as the response body. A marshalling failure is
// logged; the status line is already sent by then, so the client sees
// a truncated body rather than a misleading 200-with-error-JSON.
func (h *handler) writeJSON(w http.ResponseWriter, v any) {
	if err := json.NewEncoder(w).Encode(v); err != nil {
		h.log.Error("inspect: encode response failed", "error", err)
	}
}

// writeError emits the single error shape, with a generic message.
func writeError(w http.ResponseWriter, status int, msg string) {
	w.WriteHeader(status)
	// Best-effort: the status is already written, so an encode
	// failure here has no recovery beyond the caller's own logging.
	_ = json.NewEncoder(w).Encode(errorBody{Error: msg, Status: status})
}

// --- parsing ---

func parseInt32(s string) (int32, error) {
	v, err := strconv.ParseInt(s, 10, 32)
	return int32(v), err
}

func parseInt64Query(r *http.Request, key string, def int64) (int64, error) {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return def, nil
	}
	return strconv.ParseInt(raw, 10, 64)
}

// parseLimit returns the effective page size: the default when absent
// or non-positive, clamped to MaxRecordLimit. A non-numeric value is
// an error rather than a silent default — a client sending limit=many
// has a bug, and defaulting would hide it.
func parseLimit(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return DefaultRecordLimit, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, err
	}
	if v <= 0 {
		return DefaultRecordLimit, nil
	}
	if v > MaxRecordLimit {
		return MaxRecordLimit, nil
	}
	return v, nil
}
