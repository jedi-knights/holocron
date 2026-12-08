package embed

// NOTE: this file must not `import "embed"`. The package is itself
// named embed, so the identifier resolves to the enclosing package and
// the stdlib embed.FS becomes unreachable. If assets ever need
// embedding here, alias the import (`import stdembed "embed"`). The
// separate-repo decision for the dashboard means that should not
// happen — the broker binary ships no bundled UI.

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/groups"
	"github.com/jedi-knights/holocron/broker/internal/inspect"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/server"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

// adminReadHeaderTimeout bounds how long a client may take to send its
// request headers. Deliberately the only timeout set on the admin
// server: a WriteTimeout would silently kill the long-lived SSE stream
// this listener is destined to carry, so per-request work is bounded
// with the request context instead.
const adminReadHeaderTimeout = 5 * time.Second

// AdminOption configures a ListenAdmin call.
type AdminOption func(*adminOpts)

type adminOpts struct {
	tlsConfig   *tls.Config
	verifier    auth.TokenVerifier
	apiKeys     []string
	authorizer  auth.Authorizer
	corsOrigins []string
}

// WithAdminTLS serves the inspection API over TLS using cfg.
func WithAdminTLS(cfg *tls.Config) AdminOption {
	return func(o *adminOpts) { o.tlsConfig = cfg }
}

// WithAdminAuthVerifier requires a bearer credential on every
// inspection request and installs a deny-by-default authorizer, so JWT
// scopes actually gate the API. Pair with an "admin" or "admin:<topic>"
// scope in the issued token.
//
// Without this option the API is unauthenticated and every account is
// visible. Anything bound to a network needs it.
func WithAdminAuthVerifier(v auth.TokenVerifier) AdminOption {
	return func(o *adminOpts) { o.verifier = v }
}

// WithAdminAPIKeys is the legacy bearer-token equivalent of
// WithAdminAuthVerifier. Mutually exclusive with it. New deployments
// should issue signed JWTs instead — an API key carries no scopes, so
// every key holder gets the whole read surface including message
// payloads.
func WithAdminAPIKeys(keys ...string) AdminOption {
	return func(o *adminOpts) { o.apiKeys = keys }
}

// WithAdminAuthorizer overrides the authorization policy. Rarely
// needed: WithAdminAuthVerifier already installs auth.ScopeAuthorizer,
// and the no-verifier case already installs AllowAll. Supplied for
// operators embedding a custom policy.
func WithAdminAuthorizer(a auth.Authorizer) AdminOption {
	return func(o *adminOpts) { o.authorizer = a }
}

// WithAdminCORSOrigins allows cross-origin reads from the listed
// origins. Each entry must be an exact origin ("https://ops.example.com");
// "*" is rejected at Listen time.
//
// Production dashboards should not need this at all — a server-side
// proxy keeps the broker credential out of the browser and makes the
// request same-origin. The option exists for direct-from-browser
// development convenience.
func WithAdminCORSOrigins(origins ...string) AdminOption {
	return func(o *adminOpts) { o.corsOrigins = origins }
}

// ListenAdmin starts an HTTP server on addr serving the read-only JSON
// inspection API under /api/v1. Returns the bound address. The server
// runs until the Broker is Closed.
//
// This is deliberately a separate listener from ListenMetrics. The
// inspection API returns message payloads, and the metrics port is by
// convention an unauthenticated scrape endpoint that operators have
// already firewalled open — adding a payload-reading surface there
// would hand existing deployments an exfiltration path without any
// config change on their side.
func (b *Broker) ListenAdmin(addr string, opts ...AdminOption) (string, error) {
	cfg := adminOpts{}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.verifier != nil && len(cfg.apiKeys) > 0 {
		return "", errors.New("embed: WithAdminAPIKeys and WithAdminAuthVerifier are mutually exclusive")
	}
	for _, origin := range cfg.corsOrigins {
		if origin == "*" {
			return "", errors.New("embed: admin CORS origin \"*\" is not allowed; list exact origins")
		}
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return "", errors.New("embed: broker is closed")
	}
	if b.adminSrv != nil {
		b.mu.Unlock()
		return "", errors.New("embed: admin server already running")
	}
	b.mu.Unlock()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", fmt.Errorf("embed: admin listen %s: %w", addr, err)
	}
	if cfg.tlsConfig != nil {
		ln = tls.NewListener(ln, cfg.tlsConfig)
	}

	var handlerOpts []inspect.Option
	switch {
	case cfg.verifier != nil:
		handlerOpts = append(handlerOpts,
			inspect.WithVerifier(cfg.verifier),
			inspect.WithAuthorizer(auth.ScopeAuthorizer{}))
	case len(cfg.apiKeys) > 0:
		handlerOpts = append(handlerOpts,
			inspect.WithVerifier(auth.NewAPIKeyVerifier(cfg.apiKeys...)),
			// An API key carries no scopes, so ScopeAuthorizer would
			// deny every request. Key possession is the whole
			// authorization decision in this legacy mode.
			inspect.WithAuthorizer(auth.AllowAllAuthorizer{}))
	}
	// An explicit authorizer wins over the defaults chosen above.
	if cfg.authorizer != nil {
		handlerOpts = append(handlerOpts, inspect.WithAuthorizer(cfg.authorizer))
	}

	// The live event stream is account-scoped on this listener, unlike
	// the unauthenticated one on the metrics port.
	handlerOpts = append(handlerOpts, inspect.WithEventStream(b.accountScopedEventsHandler))

	handler := adminCORS(cfg.corsOrigins, inspect.NewHandler(&adminSource{b: b}, handlerOpts...))
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: adminReadHeaderTimeout}

	b.mu.Lock()
	// Close may have run while the listener was being set up. Bail
	// rather than leaking a server the Close path has already walked
	// past.
	if b.closed {
		b.mu.Unlock()
		_ = ln.Close()
		return "", errors.New("embed: broker is closed")
	}
	b.adminSrv = srv
	b.adminAddr = ln.Addr()
	b.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()

	return ln.Addr().String(), nil
}

// AdminAddr returns the bound address of the inspection API, or the
// empty string when ListenAdmin has not been called.
func (b *Broker) AdminAddr() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.adminAddr == nil {
		return ""
	}
	return b.adminAddr.String()
}

// adminCORS wraps h with an exact-origin CORS allowlist. With no
// configured origins it is a pass-through, which is the default: the
// browser same-origin policy is a useful extra barrier in front of a
// payload-reading API, and the recommended deployment proxies
// server-side so no CORS is needed at all.
//
// Vary: Origin is always set when an allowlist is configured so a
// shared cache cannot serve one origin's allowed response to another.
func adminCORS(origins []string, h http.Handler) http.Handler {
	if len(origins) == 0 {
		return h
	}
	allowed := make(map[string]struct{}, len(origins))
	for _, o := range origins {
		allowed[o] = struct{}{}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); origin != "" {
			if _, ok := allowed[origin]; ok {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Access-Control-Allow-Methods", http.MethodGet)
			}
		}
		h.ServeHTTP(w, r)
	})
}

// adminSource adapts the Broker's internals to inspect.Source. It is
// the only code that reaches into the unexported core / registry /
// eventBus / srv fields on behalf of the HTTP layer, which keeps
// embed.go from growing and lets the handlers be tested against a fake.
type adminSource struct{ b *Broker }

var _ inspect.Source = (*adminSource)(nil)

func (s *adminSource) NodeID() string {
	if c := s.b.core.Cluster(); c != nil {
		return c.NodeID()
	}
	return ""
}

func (s *adminSource) IsLeader() bool { return s.b.IsLeader() }

func (s *adminSource) WireListener() bool { return s.b.wireServer() != nil }

func (s *adminSource) EventSubscribers() int {
	if s.b.eventBus == nil {
		return 0
	}
	return s.b.eventBus.SubscriberCount()
}

func (s *adminSource) EventsDropped() int64 {
	if s.b.eventBus == nil {
		return 0
	}
	return s.b.eventBus.DroppedEvents()
}

func (s *adminSource) Topics() []proto.TopicConfig { return s.b.registry.List() }

func (s *adminSource) Topic(name string) (proto.TopicConfig, error) {
	cfg, err := s.b.registry.Get(name)
	if err != nil {
		return proto.TopicConfig{}, translateNotFound(err, topic.ErrTopicNotFound)
	}
	return cfg, nil
}

func (s *adminSource) HighWater(ctx context.Context, p proto.PartitionRef) (int64, error) {
	hw, err := s.b.core.HighWater(ctx, p)
	if err != nil {
		return 0, translateNotFound(err, topic.ErrTopicNotFound)
	}
	return hw, nil
}

func (s *adminSource) Read(ctx context.Context, p proto.PartitionRef, from int64, maxRecords int) ([]proto.Record, error) {
	recs, err := s.b.core.Read(ctx, p, from, maxRecords)
	if err != nil {
		return nil, translateNotFound(err, topic.ErrTopicNotFound)
	}
	return recs, nil
}

func (s *adminSource) HasGroupManager() bool { return s.b.core.Groups() != nil }

func (s *adminSource) Groups() []groups.GroupSummary {
	mgr := s.b.core.Groups()
	if mgr == nil {
		return nil
	}
	return mgr.List()
}

func (s *adminSource) DescribeGroup(name string) (groups.GroupDetails, error) {
	mgr := s.b.core.Groups()
	if mgr == nil {
		return groups.GroupDetails{}, fmt.Errorf("group %q: %w", name, inspect.ErrNotFound)
	}
	details, err := mgr.Describe(name)
	if err != nil {
		return groups.GroupDetails{}, translateNotFound(err, groups.ErrUnknownGroup)
	}
	return details, nil
}

func (s *adminSource) GroupOffsets(name string) []groups.OffsetEntry {
	mgr := s.b.core.Groups()
	if mgr == nil {
		return nil
	}
	return mgr.ListOffsets(name)
}

func (s *adminSource) Lag(ctx context.Context) []metrics.LagSample {
	return s.b.core.LagSnapshot(ctx)
}

func (s *adminSource) Clients() []server.ClientInfo {
	srv := s.b.wireServer()
	if srv == nil {
		return nil
	}
	return srv.ClientSnapshot()
}

// wireServer returns the wire listener under the Broker lock, or nil
// when Listen was never called. Read through an accessor because the
// admin API runs on its own goroutines and srv is written by Listen.
func (b *Broker) wireServer() *server.Server {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.srv
}

// translateNotFound maps a provider's own missing-resource sentinel to
// inspect.ErrNotFound, preserving the original error for the server's
// logs. Anything else passes through and the handler reports it as an
// internal error without echoing the text to the client.
func translateNotFound(err, notFound error) error {
	if errors.Is(err, notFound) {
		return fmt.Errorf("%w: %s", inspect.ErrNotFound, sanitize(err))
	}
	return err
}

// sanitize keeps a translated error's text to its first line so a
// multi-line wrapped chain does not end up in a log field.
func sanitize(err error) string {
	msg := err.Error()
	if i := strings.IndexByte(msg, '\n'); i >= 0 {
		return msg[:i]
	}
	return msg
}
