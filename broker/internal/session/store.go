package session

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// Store is the ClientID-keyed session registry. One per broker
// process. Safe for concurrent use.
//
// Lifecycle semantics (per ADR-0005):
//   - Acquire(id, expiry) registers a new session or resumes an
//     existing one. Returns the Session handle.
//   - Release(id) marks the session detached and arms its expiry
//     timer: Sweep evicts it once ExpiresAt is in the past.
//   - Acquire during the expiry window restores the session
//     (ExpiresAt cleared, state preserved).
//
// Clock is injectable for deterministic tests.
type Store struct {
	mu       sync.Mutex
	sessions map[string]*Session
	now      func() time.Time
}

// Option configures a Store.
type Option func(*Store)

// WithClock injects a non-default clock source. Production code
// should leave the default (time.Now); tests supply a fake so expiry
// windows can be driven deterministically.
func WithClock(now func() time.Time) Option {
	return func(s *Store) { s.now = now }
}

// NewStore constructs an empty Store.
func NewStore(opts ...Option) *Store {
	s := &Store{
		sessions: make(map[string]*Session),
		now:      time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Session is one registered client. Fields exposed read-only to
// callers who need to inspect state (slice 5's disk persistence
// walks it, slice 6's CLI prints it). Mutations go through the
// Store's methods — Release, Touch, SetAttachment — so the mutex is
// honored.
type Session struct {
	// ClientID is the client-supplied identifier the Store keys by.
	// Treated as opaque by this package; higher layers may enforce
	// reserved-prefix or length rules.
	ClientID string

	// ExpiryInterval is the maximum window a session may live
	// disconnected before Sweep evicts it. Declared on Acquire;
	// unchanged by Release.
	ExpiryInterval time.Duration

	// ExpiresAt is the instant at which Sweep will evict this
	// session if still detached. Zero when the session is attached
	// to a client.
	ExpiresAt time.Time

	// Attachment is an opaque slot higher layers use to hang the
	// session-scoped state they own. slice 3 stores a durable
	// pubsub buffer handle here; slice 4 may store queue flow-
	// control state. The session package itself does not interpret
	// the slot.
	Attachment any

	// attached is true between Acquire and Release. Internal; callers
	// read via (*Store).IsAttached.
	attached bool
}

// Sentinel errors a caller can test via errors.Is.
var (
	// ErrInvalidClientID is returned by Acquire when the client ID
	// is empty. Callers that want prefix / length rules layer them
	// on top; this is the minimum sanity check.
	ErrInvalidClientID = errors.New("session: invalid client id")

	// ErrInvalidExpiry is returned by Acquire when ExpiryInterval
	// is negative. Zero is legal (= session evicted on first Release
	// Sweep).
	ErrInvalidExpiry = errors.New("session: invalid expiry interval")

	// ErrUnknownSession is returned by Release/Touch on an ID that
	// is not registered.
	ErrUnknownSession = errors.New("session: unknown session")
)

// Acquire registers a new session or resumes an existing one. On
// resume, the stored ExpiryInterval is updated to the new value
// (matches MQTT 5.0 §3.1.2.11.2: later CONNECT carries the
// authoritative interval).
func (s *Store) Acquire(clientID string, expiry time.Duration) (*Session, error) {
	if clientID == "" {
		return nil, fmt.Errorf("%w: empty", ErrInvalidClientID)
	}
	if expiry < 0 {
		return nil, fmt.Errorf("%w: %v", ErrInvalidExpiry, expiry)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[clientID]
	if !ok {
		sess = &Session{
			ClientID:       clientID,
			ExpiryInterval: expiry,
			attached:       true,
		}
		s.sessions[clientID] = sess
		return sess, nil
	}
	sess.ExpiryInterval = expiry
	sess.ExpiresAt = time.Time{}
	sess.attached = true
	return sess, nil
}

// Release marks the session detached and stamps ExpiresAt =
// now + ExpiryInterval. Returns ErrUnknownSession if the ID is not
// registered. Idempotent on an already-released session — a second
// Release refreshes the expiry window to now + interval.
func (s *Store) Release(clientID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[clientID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownSession, clientID)
	}
	sess.attached = false
	sess.ExpiresAt = s.now().Add(sess.ExpiryInterval)
	return nil
}

// Get returns a snapshot of the session or ErrUnknownSession. Safe
// for callers that want to inspect state (slice 6's CLI prints it)
// without mutating the store.
func (s *Store) Get(clientID string) (*Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[clientID]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownSession, clientID)
	}
	// Return a copy so callers mutating Attachment through the
	// snapshot cannot race the store's locks. Callers that need
	// the real session handle (higher layers, not tests) use
	// Acquire.
	snap := *sess
	return &snap, nil
}

// SetAttachment replaces the session's Attachment slot. Used by
// higher layers (pubsub durable buffer, queue flow state) to
// re-hydrate on resume. Caller holds no lock; the method takes the
// store lock internally.
func (s *Store) SetAttachment(clientID string, attachment any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[clientID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownSession, clientID)
	}
	sess.Attachment = attachment
	return nil
}

// IsAttached reports whether the session is currently held by a
// client (between Acquire and Release). Returns false for unknown
// sessions — the caller cannot distinguish "unknown" from "detached"
// through this method, so test for known via Get when the distinction
// matters.
func (s *Store) IsAttached(clientID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[clientID]
	if !ok {
		return false
	}
	return sess.attached
}

// Sweep removes every detached session whose ExpiresAt is in the
// past. Returns the number evicted. Attached sessions are never
// swept — ExpiresAt is zero while attached, and the Before check
// treats zero time as never-expired.
//
// Intended to be driven by a broker-level ticker in production and
// called directly by tests that want deterministic expiry.
func (s *Store) Sweep() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	evicted := 0
	for id, sess := range s.sessions {
		if sess.attached {
			continue
		}
		if sess.ExpiresAt.IsZero() || !sess.ExpiresAt.Before(now) {
			continue
		}
		delete(s.sessions, id)
		evicted++
	}
	return evicted
}

// Size returns the current session count — detached + attached.
// Used by the slice-6 CLI and by tests asserting Sweep behavior.
func (s *Store) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions)
}
