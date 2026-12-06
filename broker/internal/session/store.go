package session

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

// persistedSession is the on-disk shape of one entry. Only metadata
// fields that are meaningful across restart make it into the file —
// the Attachment slot is in-memory and higher layers re-hydrate it
// on resume (QoS 1 pubsub subscribers re-attach on Subscribe).
type persistedSession struct {
	ClientID       string        `json:"client_id"`
	ExpiryInterval time.Duration `json:"expiry_interval_ns"`
	// ExpiresAt is encoded as RFC3339 for readability; a zero value
	// at save-time means the session was attached, and Load rewrites
	// it to now + ExpiryInterval so the formerly-owner has a bounded
	// window to resume before Sweep evicts it.
	ExpiresAt time.Time `json:"expires_at"`
	Attached  bool      `json:"attached"`
}

// persistedFile is the top-level file shape. Versioned so a future
// format change can migrate cleanly instead of silently mis-parsing.
type persistedFile struct {
	Version  int                `json:"version"`
	Sessions []persistedSession `json:"sessions"`
}

const persistedFileVersion = 1

// Save writes the session table to path atomically (via a temp file
// + rename). Only the metadata fields are persisted — the Attachment
// slot is in-memory and must be re-armed by higher layers on resume.
// Called from embed.Broker.Close in slice 5; direct callers in tests
// drive it explicitly.
func (s *Store) Save(path string) error {
	s.mu.Lock()
	snapshot := make([]persistedSession, 0, len(s.sessions))
	for _, sess := range s.sessions {
		snapshot = append(snapshot, persistedSession{
			ClientID:       sess.ClientID,
			ExpiryInterval: sess.ExpiryInterval,
			ExpiresAt:      sess.ExpiresAt,
			Attached:       sess.attached,
		})
	}
	s.mu.Unlock()

	data, err := json.MarshalIndent(persistedFile{
		Version:  persistedFileVersion,
		Sessions: snapshot,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("session: marshal: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("session: write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("session: rename %s -> %s: %w", tmp, path, err)
	}
	return nil
}

// Load rehydrates the session table from path. Missing file is not
// an error — the first start of a fresh broker has nothing to load.
// Sessions restored from disk are always detached; sessions that
// were attached at Save time get a fresh ExpiresAt of now +
// ExpiryInterval so their owners have a bounded window to resume.
// Sessions whose persisted ExpiresAt is already in the past are
// dropped — equivalent to Sweep having fired just before shutdown.
func (s *Store) Load(path string) error {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("session: read %s: %w", path, err)
	}
	var f persistedFile
	if err := json.Unmarshal(data, &f); err != nil {
		return fmt.Errorf("session: unmarshal %s: %w", path, err)
	}
	if f.Version != persistedFileVersion {
		return fmt.Errorf("session: unsupported version %d (want %d)", f.Version, persistedFileVersion)
	}
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range f.Sessions {
		expiresAt := p.ExpiresAt
		if p.Attached {
			// The owner was connected at save-time; stamp a fresh
			// expiry so the session does not linger forever after
			// a crash where the owner never reconnects.
			expiresAt = now.Add(p.ExpiryInterval)
		} else if !expiresAt.IsZero() && expiresAt.Before(now) {
			// Already expired while the broker was down.
			continue
		}
		s.sessions[p.ClientID] = &Session{
			ClientID:       p.ClientID,
			ExpiryInterval: p.ExpiryInterval,
			ExpiresAt:      expiresAt,
			attached:       false,
		}
	}
	return nil
}
