// Package embed bundles a broker, storage, and registry behind a single
// public handle. It is the entry point for tests, demos, and the daemon
// process — anything that wants to run a broker in the same process as
// itself without reaching into broker/internal.
package embed

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jedi-knights/holocron/broker/inproc"
	"github.com/jedi-knights/holocron/broker/internal/audit"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/broker"
	"github.com/jedi-knights/holocron/broker/internal/cluster"
	"github.com/jedi-knights/holocron/broker/internal/events"
	"github.com/jedi-knights/holocron/broker/internal/groups"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/mqtt"
	"github.com/jedi-knights/holocron/broker/internal/pubsub"
	brokerqueue "github.com/jedi-knights/holocron/broker/internal/queue"
	"github.com/jedi-knights/holocron/broker/internal/server"
	"github.com/jedi-knights/holocron/broker/internal/session"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/tenantstatus"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// MQTTOption configures a ListenMQTT call.
type MQTTOption func(*mqttOpts)

type mqttOpts struct {
	tlsConfig *tls.Config
	authFn    mqtt.AuthFunc
}

// WithMQTTTLS wraps the MQTT listener in TLS using the supplied
// config. Mirror of WithTLS for the native wire — operators can
// reuse the same *tls.Config across both listeners or hold a
// separate cert chain for the MQTT port.
func WithMQTTTLS(cfg *tls.Config) MQTTOption {
	return func(o *mqttOpts) { o.tlsConfig = cfg }
}

// MQTTAuthFunc is the embed-level alias for mqtt.AuthFunc so
// callers do not need to import broker/internal/mqtt directly.
type MQTTAuthFunc = mqtt.AuthFunc

// MQTTReasonCode is the embed-level alias for mqtt.ReasonCode so
// MQTTAuthFunc implementations can return a specific reason
// without importing the internal package.
type MQTTReasonCode = mqtt.ReasonCode

// MQTT reason-code constants an MQTTAuthFunc commonly needs. These
// forward to mqtt's canonical values; add more if an operator
// callback ever needs a different code.
const (
	MQTTReasonSuccess               = mqtt.ReasonSuccess
	MQTTReasonBadUserNameOrPassword = mqtt.ReasonBadUserNameOrPassword
	MQTTReasonNotAuthorized         = mqtt.ReasonNotAuthorized
)

// WithMQTTAuth installs a UserName/Password validator on the MQTT
// listener. Return ok=false + a reason code to reject the CONNECT;
// a nil callback (the default) admits every client regardless of
// credentials.
func WithMQTTAuth(fn MQTTAuthFunc) MQTTOption {
	return func(o *mqttOpts) { o.authFn = fn }
}

// ListenMQTT starts an MQTT 5.0 TCP listener on addr. Clients that
// speak MQTT 5.0 can connect, authenticate with a Client ID, and
// publish / subscribe through the same pubsub.Router the native
// wire uses (ADR-0004: one namespace across wire adapters). The
// listener runs until Close; returns the bound address so a caller
// that passed "127.0.0.1:0" can discover the chosen port.
//
// Options: WithMQTTTLS(cfg) wraps the listener in TLS.
func (b *Broker) ListenMQTT(addr string, opts ...MQTTOption) (string, error) {
	cfg := mqttOpts{}
	for _, o := range opts {
		o(&cfg)
	}
	l, err := b.ensureMQTTListener(cfg.authFn)
	if err != nil {
		return "", err
	}
	var listenOpts []mqtt.ListenOption
	if cfg.tlsConfig != nil {
		listenOpts = append(listenOpts, mqtt.WithTLS(cfg.tlsConfig))
	}
	a, err := l.Listen(addr, listenOpts...)
	if err != nil {
		return "", fmt.Errorf("embed: mqtt listen %s: %w", addr, err)
	}
	return a.String(), nil
}

// ListenMQTTWebSocket starts an MQTT-over-WebSocket listener on
// addr + path per MQTT 5.0 Section 6 + RFC 6455. Browser clients
// and MQTT infra that only speak WS (HiveMQ MQTT browser SDK, the
// mosquitto WS build, etc.) connect here; the upgraded conn feeds
// into the same pubsub.Router as the TCP listener. Requires
// ListenMQTT or an earlier ListenMQTTWebSocket to have initialised
// the shared mqtt.Listener; if neither has run, this call creates
// it. path may be empty (defaults to "/mqtt").
//
// Options: WithMQTTTLS(cfg) wraps the listener in TLS — i.e. wss://.
// WithMQTTAuth is honored on the Listener's first init call and
// ignored on subsequent calls (the Listener holds one AuthFunc).
func (b *Broker) ListenMQTTWebSocket(addr, path string, opts ...MQTTOption) (string, error) {
	cfg := mqttOpts{}
	for _, o := range opts {
		o(&cfg)
	}
	l, err := b.ensureMQTTListener(cfg.authFn)
	if err != nil {
		return "", err
	}
	var listenOpts []mqtt.ListenOption
	if cfg.tlsConfig != nil {
		listenOpts = append(listenOpts, mqtt.WithTLS(cfg.tlsConfig))
	}
	a, err := l.ListenWebSocket(addr, path, listenOpts...)
	if err != nil {
		return "", fmt.Errorf("embed: mqtt ws listen %s%s: %w", addr, path, err)
	}
	return a.String(), nil
}

// ensureMQTTListener lazily constructs the shared mqtt.Listener so
// ListenMQTT and ListenMQTTWebSocket can share sessions, router,
// and $SYS state. authFn is installed on first-create only.
func (b *Broker) ensureMQTTListener(authFn mqtt.AuthFunc) (*mqtt.Listener, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, errors.New("embed: broker is closed")
	}
	if b.mqttListener != nil {
		return b.mqttListener, nil
	}
	l := mqtt.NewListener(b.sessions)
	l.SetRouter(b.pubsub)
	if authFn != nil {
		l.SetAuth(authFn)
	}
	b.mqttListener = l
	return l, nil
}

// TopicSpec re-exports the registry's topic creation spec so callers don't
// need to import broker/internal/topic.
type TopicSpec = topic.Spec

// dedupTopic is the single-partition internal topic where the
// disk broker persists producer-idempotency checkpoints so dedup
// state survives a restart.
const dedupTopic = "__holocron_dedup"

// topicsFileName is the JSON file inside the data dir that persists topic
// metadata across restarts.
const topicsFileName = "topics.json"

// sessionsFileName is the JSON file inside the data dir where the
// session table is persisted (M3 slice 5). Only metadata is written;
// the Attachment slot is in-memory and higher layers re-hydrate it
// on resume.
const sessionsFileName = "sessions.json"

// defaultSessionSweepInterval is how often the background session
// sweeper runs when embed.NewMemory / NewDisk constructs the broker.
// A short interval would churn the Store lock for little gain; a
// long interval leaves evicted-session memory in the map longer.
// 30 s is a middle ground — session expiry is minutes-to-hours in
// practice so sub-minute precision does not matter.
const defaultSessionSweepInterval = 30 * time.Second

// Broker is an in-process broker handle. It owns the storage backend, the
// topic registry, and the pub/sub coordinator, and exposes the SDK
// Transport that producers and consumers connect through.
type Broker struct {
	store           storage.Store
	registry        *topic.Registry
	core            *broker.Broker
	transport       *inproc.Transport
	cluster         *cluster.Cluster
	metrics         *metrics.Registry
	eventBus        *events.Bus
	activityTracker *events.ActivityTracker
	// stopActivityEmit stops the background topic.activity ticker;
	// nil before startActivityEmitter runs. Same stop-and-wait
	// pattern as the retention sweeper.
	stopActivityEmit   context.CancelFunc
	activityEmitDoneCh chan struct{}
	activityInterval   time.Duration
	// clientChurn turns the metrics registry's monotonic connection
	// totals into the per-window deltas client.activity reports. Zero
	// value is ready to use.
	clientChurn  clientChurn
	queues       *brokerqueue.Manager
	pubsub       *pubsub.Router
	sessions     *session.Store
	mqttListener *mqtt.Listener
	// pubsubDropped is the broker-global pub/sub drop metric.
	// Incremented every time a slow subscriber's buffer overflows
	// (ADR-0011). Exposed via SweepPubSubDropped for tests.
	pubsubDropped atomic.Int64

	// sessionsPath, when non-empty, is the file where the session
	// table is persisted across restart. Set by NewDisk; NewMemory
	// leaves it empty so an in-memory broker does not touch the disk.
	sessionsPath string
	// stopSessionSweep stops the background session-expiry sweeper
	// goroutine. Nil before the sweeper starts; stopRet-style pattern
	// — cancel + wait on the done channel.
	stopSessionSweep     context.CancelFunc
	sessionSweepDoneCh   chan struct{}
	sessionSweepInterval time.Duration

	mu        sync.Mutex
	closed    bool
	stopRet   context.CancelFunc
	retDoneCh chan struct{}
	// sweepRetention runs one full retention/compaction pass. Set at
	// construction whenever any sweeper setting is on, independently of
	// whether the background ticker was started, so FlushRetention
	// works on a broker whose interval is disabled.
	sweepRetention func() error
	srv            *server.Server
	metricsSrv     *http.Server
	metricsAddr    net.Addr
	// adminSrv serves the read-only JSON inspection API. Separate
	// from metricsSrv on purpose — see ListenAdmin.
	adminSrv  *http.Server
	adminAddr net.Addr
}

// ClusterPeer re-exports cluster.Peer so callers don't import broker/internal.
type ClusterPeer = cluster.Peer

// ErrTopicExists is returned by CreateTopic when a topic with the
// given name already exists. Re-exported from the internal topic
// package so callers building idempotent create-or-use flows (the
// kv module's CreateBucket, for example) can detect the case without
// importing broker/internal.
var ErrTopicExists = topic.ErrTopicExists

// ClusterConfig configures multi-node cluster mode.
type ClusterConfig struct {
	NodeID        string        // unique per node
	BindAddr      string        // host:port for Raft RPC
	AdvertiseAddr string        // address peers should dial; defaults to BindAddr
	Peers         []ClusterPeer // initial cluster membership
	Bootstrap     bool          // true on the first node only

	// TLSConfig, when non-nil, encrypts the inter-node Raft transport.
	// The same *tls.Config is used for both inbound (listener) and
	// outbound (dial) handshakes, so it must carry a cert chain plus a
	// trust root that satisfies both directions. Nil keeps the
	// plaintext Raft transport (suitable only for closed networks).
	TLSConfig *tls.Config
}

// NewMemory returns a Broker backed by an in-memory store. Topic metadata,
// committed offsets, and group state all live only in RAM. Suitable for
// tests and the in-memory demo.
func NewMemory() *Broker {
	store := storage.NewMemoryStore()
	registry := topic.NewRegistry()
	m := metrics.New()
	eventBus := events.NewBus()
	gm := groups.NewManager(groups.NewMemoryOffsetStore(), registry.PartitionsFor,
		groups.WithRebalanceObserver(publishRebalance(eventBus)))
	activityTracker := events.NewActivityTracker()
	core := broker.New(store, registry,
		broker.WithGroupManager(gm),
		broker.WithMetrics(m),
		broker.WithEventBus(eventBus),
		broker.WithActivityTracker(activityTracker),
	)
	m.SetLagProvider(func() []metrics.LagSample { return core.LagSnapshot(context.Background()) })
	// The bus already counted subscribers and drops; nothing a scrape
	// could reach reported them, so a lossy event stream was invisible
	// to monitoring.
	m.SetEventBusProvider(func() (int, int64) {
		return eventBus.SubscriberCount(), eventBus.DroppedEvents()
	})
	queues := brokerqueue.NewManager(
		brokerqueue.WithNameExistsChecker(topicNameExistsIn(registry)),
	)
	router := pubsub.NewRouter()
	sessions := session.NewStore()
	tr := inproc.New(core)
	tr.SetQueueManager(queues)
	tr.SetPubSubRouter(router)
	b := &Broker{
		store:                store,
		registry:             registry,
		core:                 core,
		transport:            tr,
		metrics:              m,
		eventBus:             eventBus,
		activityTracker:      activityTracker,
		activityInterval:     events.DefaultActivityInterval,
		pubsub:               router,
		sessions:             sessions,
		queues:               queues,
		sessionSweepInterval: defaultSessionSweepInterval,
	}
	b.startSessionSweeper()
	b.startActivityEmitter()
	return b
}

// topicNameExistsIn returns a checker closure for queue.Manager's
// WithNameExistsChecker option — true iff registry already knows a
// log topic by that name (ADR-0004 cross-model namespace guard).
func topicNameExistsIn(registry *topic.Registry) func(string) bool {
	return func(name string) bool {
		_, err := registry.Get(name)
		return err == nil
	}
}

// DiskOption configures a disk-backed Broker.
type DiskOption func(*diskConfig)

type diskConfig struct {
	segmentBytes          int64
	retention             time.Duration
	retentionBytes        int64
	accountRetentionBytes map[string]int64
	retentionTickInt      time.Duration
	compactionEnabled     bool
	cluster               *ClusterConfig
}

// WithSegmentBytes sets the segment-rollover threshold (default 1 GiB).
func WithSegmentBytes(n int64) DiskOption {
	return func(c *diskConfig) { c.segmentBytes = n }
}

// WithRetention enables time-based retention with the given window. A
// background sweeper deletes whole segments whose last record is older
// than the cutoff. Zero (the default) disables retention.
func WithRetention(d time.Duration) DiskOption {
	return func(c *diskConfig) { c.retention = d }
}

// WithSizeRetention enables size-based retention. The sweeper deletes
// oldest sealed segments per partition while the partition's total
// on-disk size exceeds maxBytes. The active segment is never removed.
// Zero (the default) disables size retention. Time and size retention
// can both be enabled; both run on the same sweeper interval.
func WithSizeRetention(maxBytes int64) DiskOption {
	return func(c *diskConfig) { c.retentionBytes = maxBytes }
}

// WithCompaction enables Kafka-style log compaction across every
// partition's sealed segments. The sweeper, on each tick, rewrites
// sealed segments to keep only the latest record per key. Tombstones
// (records with nil Value) drop their key. The active segment is
// untouched. Off by default.
func WithCompaction() DiskOption {
	return func(c *diskConfig) { c.compactionEnabled = true }
}

// WithAccountRetentionBytes caps the on-disk bytes each account's
// partitions may hold. Enforcement fires at the retention tick, like
// WithSizeRetention, but scoped per account: a topic's Account claim
// (set server-side at CreateTopic from the Principal) selects the
// applicable cap.
//
// Accounts absent from the map are not pruned by this axis — the
// global WithSizeRetention still applies if set. When both a global
// and an account cap apply, the per-account cap takes precedence
// (deliberately NOT the min-of-both: operators configure the account
// cap specifically to override the global default for that tenant).
//
// The cap is per-partition (matching WithSizeRetention's semantics):
// a topic with four partitions can hold 4 × cap bytes across them.
func WithAccountRetentionBytes(caps map[string]int64) DiskOption {
	return func(c *diskConfig) { c.accountRetentionBytes = caps }
}

// WithRetentionInterval sets how often the sweeper runs (default 5m).
func WithRetentionInterval(d time.Duration) DiskOption {
	return func(c *diskConfig) { c.retentionTickInt = d }
}

// WithCluster turns on multi-node Raft replication. Produces and topic
// creation route through Raft Apply; followers reply with NotLeader so
// the SDK can redirect.
func WithCluster(cfg ClusterConfig) DiskOption {
	return func(c *diskConfig) { c.cluster = &cfg }
}

// NewDisk returns a Broker rooted at dir. Existing topic metadata and
// segment data are recovered; new topics are persisted to <dir>/topics.json.
func NewDisk(dir string, opts ...DiskOption) (*Broker, error) {
	cfg := diskConfig{
		segmentBytes:     0,
		retention:        0,
		retentionTickInt: 5 * time.Minute,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	storeOpts := []storage.FileStoreOption{}
	if cfg.segmentBytes > 0 {
		storeOpts = append(storeOpts, storage.WithSegmentBytes(cfg.segmentBytes))
	}
	store, err := storage.NewFileStore(dir, storeOpts...)
	if err != nil {
		return nil, err
	}

	registry := topic.NewRegistry()
	topicsPath := filepath.Join(dir, topicsFileName)
	if err := topic.LoadFile(registry, topicsPath); err != nil {
		return nil, err
	}
	registry.SetPersistHook(func(snapshot []proto.TopicConfig) error {
		return topic.SaveFile(topicsPath, snapshot)
	})

	// Persist offsets via the broker's own log: __holocron_offsets,
	// single partition, compaction-enabled. This is the same trick the
	// schema registry uses for its metadata. Falls back to the
	// JSON-file store if topic creation fails for any reason.
	if err := registry.Create(topic.Spec{Name: groups.DefaultOffsetsTopic, PartitionCount: 1}); err != nil &&
		!errors.Is(err, topic.ErrTopicExists) {
		return nil, fmt.Errorf("offsets topic: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	offsetsStore, err := groups.OpenTopicOffsetStore(ctx, store, groups.DefaultOffsetsTopic)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("offsets store: %w", err)
	}
	// Constructed ahead of the group manager, which notifies it on
	// every rebalance. The bus has no dependencies of its own, so
	// hoisting it is the smallest way to satisfy that ordering.
	eventBus := events.NewBus()
	gm := groups.NewManager(offsetsStore, registry.PartitionsFor,
		groups.WithRebalanceObserver(publishRebalance(eventBus)))

	// Persist producer-idempotency dedup checkpoints to a single-
	// partition `__holocron_dedup` topic so retries that span a
	// broker restart still dedup. Each broker.Publish that carries
	// producer headers writes a record here; on startup (below)
	// we replay the topic into the broker's in-memory dedup table.
	if err := registry.Create(topic.Spec{Name: dedupTopic, PartitionCount: 1}); err != nil &&
		!errors.Is(err, topic.ErrTopicExists) {
		return nil, fmt.Errorf("dedup topic: %w", err)
	}

	m := metrics.New()
	activityTracker := events.NewActivityTracker()
	brokerOpts := []broker.Option{
		broker.WithGroupManager(gm),
		broker.WithMetrics(m),
		broker.WithEventBus(eventBus),
		broker.WithActivityTracker(activityTracker),
		broker.WithDedupTopic(dedupTopic),
	}
	var cl *cluster.Cluster
	var fsm *cluster.FSM
	if cfg.cluster != nil {
		fsm = cluster.NewFSM(store, registry)
		peers := make([]cluster.Peer, 0, len(cfg.cluster.Peers))
		// ClusterPeer is a type alias for cluster.Peer (line ~67), so
		// the slice-to-slice copy is just an append on each element —
		// no field-by-field reconstruction needed.
		peers = append(peers, cfg.cluster.Peers...)
		cl, err = cluster.New(cluster.Config{
			NodeID:        cfg.cluster.NodeID,
			BindAddr:      cfg.cluster.BindAddr,
			AdvertiseAddr: cfg.cluster.AdvertiseAddr,
			DataDir:       filepath.Join(dir, "raft"),
			Peers:         peers,
			Bootstrap:     cfg.cluster.Bootstrap,
			TLSConfig:     cfg.cluster.TLSConfig,
		}, fsm)
		if err != nil {
			return nil, err
		}
		brokerOpts = append(brokerOpts, broker.WithCluster(cl))
	}

	core := broker.New(store, registry, brokerOpts...)
	m.SetLagProvider(func() []metrics.LagSample { return core.LagSnapshot(context.Background()) })
	// The bus already counted subscribers and drops; nothing a scrape
	// could reach reported them, so a lossy event stream was invisible
	// to monitoring.
	m.SetEventBusProvider(func() (int, int64) {
		return eventBus.SubscriberCount(), eventBus.DroppedEvents()
	})
	// Broker exists now — wire its NotifyAppend back into the FSM so
	// Raft-applied appends wake long-poll Fetch waiters on this node
	// (leader and followers both). Also give the FSM the metrics
	// registry so follower-side apply failures surface via
	// holocron_fsm_apply_errors_total — raft silently drops those
	// errors without this hook.
	if fsm != nil {
		fsm.SetAppendNotifier(core)
		fsm.SetMetrics(m)
		fsm.SetEvents(eventBus)
	}
	if err := hydrateDedupFromTopic(store, core); err != nil {
		return nil, fmt.Errorf("hydrate dedup: %w", err)
	}
	queues := brokerqueue.NewManager(
		brokerqueue.WithStorageDir(filepath.Join(dir, "queues")),
		brokerqueue.WithNameExistsChecker(topicNameExistsIn(registry)),
	)
	if _, err := queues.Recover(); err != nil {
		return nil, fmt.Errorf("queue recover: %w", err)
	}
	router := pubsub.NewRouter()
	sessions := session.NewStore()
	sessionsPath := filepath.Join(dir, sessionsFileName)
	if err := sessions.Load(sessionsPath); err != nil {
		return nil, fmt.Errorf("session load: %w", err)
	}
	tr := inproc.New(core)
	tr.SetQueueManager(queues)
	tr.SetPubSubRouter(router)
	b := &Broker{
		store:                store,
		registry:             registry,
		core:                 core,
		transport:            tr,
		cluster:              cl,
		metrics:              m,
		eventBus:             eventBus,
		activityTracker:      activityTracker,
		activityInterval:     events.DefaultActivityInterval,
		pubsub:               router,
		sessions:             sessions,
		queues:               queues,
		sessionsPath:         sessionsPath,
		sessionSweepInterval: defaultSessionSweepInterval,
	}
	b.startSessionSweeper()
	b.startActivityEmitter()

	if cfg.retention > 0 || cfg.retentionBytes > 0 || cfg.compactionEnabled || len(cfg.accountRetentionBytes) > 0 {
		b.sweepRetention = func() error {
			return b.sweepOnce(cfg.retention, cfg.retentionBytes,
				cfg.accountRetentionBytes, cfg.compactionEnabled)
		}
		// A non-positive interval leaves the sweeper available through
		// FlushRetention but never fires it on its own. Tests that need
		// to observe the before/after of a single pass use that: with a
		// ticker running, the "before" measurement races the sweep it is
		// supposed to precede.
		if cfg.retentionTickInt > 0 {
			ctx, cancel := context.WithCancel(context.Background())
			b.stopRet = cancel
			b.retDoneCh = make(chan struct{})
			go b.runRetention(ctx, cfg.retentionTickInt)
		}
	}
	return b, nil
}

// Transport returns the sdk.Transport that producers and consumers use.
func (b *Broker) Transport() sdk.Transport { return b.transport }

// startSessionSweeper kicks off a background goroutine that evicts
// expired sessions on sessionSweepInterval. Idempotent — repeated
// calls are a no-op. Stopped by Close, which cancels the goroutine's
// context and waits for it to exit.
func (b *Broker) startSessionSweeper() {
	if b.sessions == nil || b.stopSessionSweep != nil {
		return
	}
	interval := b.sessionSweepInterval
	if interval <= 0 {
		interval = defaultSessionSweepInterval
	}
	ctx, cancel := context.WithCancel(context.Background())
	b.stopSessionSweep = cancel
	b.sessionSweepDoneCh = make(chan struct{})
	go b.runSessionSweeper(ctx, interval)
}

func (b *Broker) runSessionSweeper(ctx context.Context, interval time.Duration) {
	defer close(b.sessionSweepDoneCh)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = b.sessions.Sweep()
		}
	}
}

// Sessions returns the broker's session store. Exposed so tests can
// drive Acquire / Release directly without a wire round trip, and so
// slice-6's CLI can read the session table through an in-process
// transport. Never nil at construction.
func (b *Broker) Sessions() *session.Store { return b.sessions }

// SweepSessions evicts expired sessions and returns the count. No-op
// if the broker has no session store (never nil at construction, so
// this is defense-in-depth). Exposed for tests that drive expiry
// with an injected fake clock; production relies on the background
// sweeper started at construction.
func (b *Broker) SweepSessions() int {
	if b.sessions == nil {
		return 0
	}
	return b.sessions.Sweep()
}

// SweepQueues reclaims every inflight queue delivery whose
// visibility timeout has elapsed, moving the record back to pending
// for re-consume. Exposed at the Broker level so tests can trigger a
// sweep deterministically; production deployments drive this via
// queue.Manager.Serve.
//
// No-op on a Broker that has no queue manager configured.
func (b *Broker) SweepQueues() int {
	if b.queues == nil {
		return 0
	}
	return b.queues.Sweep()
}

// CreateTopic registers a topic with the given spec.
// DeleteTopic removes the named topic and every record on it.
// Replicated through Raft on a clustered broker; on a single broker
// the registry and storage are updated directly. Returns
// topic.ErrTopicNotFound for an unknown name; the SDK error type
// surfaces ErrNotLeader on followers in cluster mode.
func (b *Broker) DeleteTopic(name string) error {
	return b.core.DeleteTopic(name)
}

// UpdateTopicConfig changes the named topic's retention and
// segment-size settings. retentionMs and segmentBytes <= 0 are
// "no change" so callers can adjust one knob without disturbing
// the other. Partition count is immutable.
func (b *Broker) UpdateTopicConfig(name string, retentionMs, segmentBytes int64) error {
	return b.core.UpdateTopicConfig(name, retentionMs, segmentBytes)
}

// CreateTopic registers a new log topic. Rejects the create when the
// supplied name is already in use as a queue (ADR-0004: one namespace
// per account across log / queue / pub-sub). Internal metadata topics
// that carry the reserved underscore prefix bypass this check — they
// are not user-facing and cannot collide with queue names.
func (b *Broker) CreateTopic(spec TopicSpec) error {
	if b.queues != nil && !isReservedInternalName(spec.Name) && b.queues.HasQueue(spec.Name) {
		return fmt.Errorf("%w: %q already registered as a queue", ErrNameConflict, spec.Name)
	}
	return b.core.CreateTopic(spec)
}

// ErrNameConflict is returned by CreateTopic when the supplied name is
// already registered as a queue. Re-exported from a Broker-level
// sentinel (distinct from the queue package's internal one) so SDK
// callers can detect the case without importing broker/internal.
var ErrNameConflict = errors.New("embed: name already in use by another model kind")

// isReservedInternalName matches the double-underscore convention
// Holocron uses for broker-internal metadata topics
// (__holocron_offsets, __holocron_dedup). These are not user-facing
// and must bypass the cross-model namespace guard so NewDisk's own
// bootstrap creates still succeed.
func isReservedInternalName(name string) bool {
	return strings.HasPrefix(name, "__holocron")
}

// Topics returns a snapshot of registered topics.
func (b *Broker) Topics() []proto.TopicConfig { return b.registry.List() }

// SyncFromLeader runs the Stage 9 catch-up path: for every (topic,
// partition) the local registry knows about, stream records from
// peer into the local store until the local high-water reaches the
// peer's at call time. Returns the total records appended.
//
// The peer is supplied externally — typically the cluster leader's
// wire transport, but any cluster.SyncPeer will do. The
// orchestrator doesn't auto-discover the leader because the embed
// surface shouldn't dial wire addresses on the caller's behalf;
// the caller (which already knows how to reach peers) passes one
// in.
//
// Skips partitions whose local high-water already meets the
// peer's. Goes directly through the broker's storage.Store,
// bypassing the FSM dedup guard (which is for the inverse case:
// Raft Apply entries that arrive after sync).
//
// Designed for the Stage 9 cluster join flow — a fresh follower
// runs this after Raft snapshot install and before serving reads,
// so its local store catches up on records the FSM snapshot
// didn't carry. The local broker doesn't have to be clustered:
// the operation is a generic "sync this broker's records from a
// peer," useful for migration and manual recovery as well.
func (b *Broker) SyncFromLeader(ctx context.Context, peer cluster.SyncPeer) (total int, err error) {
	if peer == nil {
		return 0, errors.New("embed: SyncFromLeader requires a non-nil peer")
	}
	store := b.core.Store()
	if store == nil {
		return 0, errors.New("embed: broker has no store")
	}
	// Gate Raft Apply while the local Store catches up: a clustered
	// broker buffers incoming Apply calls so a record produced after
	// sync starts doesn't land in the local Store at offset zero.
	// A non-clustered broker has no Apply stream to gate; the call
	// is a no-op in that case.
	cl := b.core.Cluster()
	if cl != nil {
		cl.StartSync()
		defer func() {
			if drainErr := cl.FinishSync(); drainErr != nil && err == nil {
				err = fmt.Errorf("embed: drain buffered Apply calls after sync: %w", drainErr)
			}
		}()
	}
	for _, t := range b.registry.List() {
		for i := int32(0); i < t.PartitionCount; i++ {
			pref := proto.PartitionRef{Topic: t.Name, Index: i}
			n, syncErr := cluster.SyncPartitionFromPeer(ctx, peer, store, pref)
			if syncErr != nil {
				return total, fmt.Errorf("embed: sync %v: %w", pref, syncErr)
			}
			total += n
		}
	}
	return total, nil
}

// BrokerStats is a one-call observability snapshot of the broker.
// Captured by walking the registry once so topic/partition counts
// are consistent at a single moment. Clustering fields are
// zero-valued for non-clustered brokers (NodeID=="", IsLeader=true
// since a single-node broker is its own "leader").
type BrokerStats struct {
	// TopicCount is the number of topics currently in the
	// registry.
	TopicCount int
	// PartitionCount is the sum of PartitionCount across every
	// topic. The total partition slots the broker is serving.
	PartitionCount int
	// IsLeader reports whether this broker accepts writes. Always
	// true for non-clustered brokers; for clustered brokers,
	// matches the underlying Raft state.
	IsLeader bool
	// NodeID is the broker's Raft node ID for clustered brokers,
	// empty otherwise.
	NodeID string
}

// Stats returns a one-call observability snapshot of broker state.
// Useful for monitoring loops and operator dashboards that want a
// single broker-health readout without walking the registry and
// cluster API separately.
func (b *Broker) Stats() BrokerStats {
	topics := b.registry.List()
	parts := 0
	for _, t := range topics {
		parts += int(t.PartitionCount)
	}
	stats := BrokerStats{
		TopicCount:     len(topics),
		PartitionCount: parts,
		IsLeader:       true, // default for non-clustered brokers
	}
	if c := b.core.Cluster(); c != nil {
		stats.IsLeader = c.IsLeader()
		stats.NodeID = c.NodeID()
	}
	return stats
}

// ListenMetrics starts an HTTP server on addr serving GET /metrics in
// Prometheus text format. Returns the bound address. The server runs
// until the Broker is Closed.
func (b *Broker) ListenMetrics(addr string) (string, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return "", errors.New("embed: broker is closed")
	}
	if b.metricsSrv != nil {
		b.mu.Unlock()
		return "", errors.New("embed: metrics server already running")
	}
	b.mu.Unlock()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", fmt.Errorf("embed: metrics listen %s: %w", addr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_ = b.metrics.WritePrometheus(w)
	})
	mux.HandleFunc("/events", b.eventsHandler)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	b.mu.Lock()
	b.metricsSrv = srv
	b.metricsAddr = ln.Addr()
	b.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()

	return ln.Addr().String(), nil
}

// IsLeader reports whether this broker is currently the cluster Raft
// leader. Always true for non-cluster brokers.
func (b *Broker) IsLeader() bool {
	if b.cluster == nil {
		return true
	}
	return b.cluster.IsLeader()
}

// LeaderAddr returns the network address of the current cluster leader,
// or "" for non-cluster brokers.
func (b *Broker) LeaderAddr() string {
	if b.cluster == nil {
		return ""
	}
	return b.cluster.LeaderAddr()
}

// WaitForLeader blocks until any node in the cluster has been elected
// leader (or until timeout). For non-cluster brokers it returns nil
// immediately.
func (b *Broker) WaitForLeader(timeout time.Duration) error {
	if b.cluster == nil {
		return nil
	}
	return b.cluster.WaitForLeader(timeout)
}

// ListenOption configures a Listen call.
type ListenOption func(*listenOpts)

type listenOpts struct {
	tlsConfig       *tls.Config
	apiKeys         []string
	verifier        auth.TokenVerifier
	quotas          map[string]server.Quota
	accountQuotas   map[string]server.Quota
	accountLimits   map[string]server.AccountLimits
	auditEmitter    audit.Emitter
	auditAggregator *audit.Aggregator
	tenantStatus    tenantstatus.Checker
}

// WithTLS wraps the broker's wire-protocol listener in TLS using the
// supplied config. Producer + consumer SDK callers must dial with
// `holocronnet.WithTLS(...)` (or any tls-aware Transport) to match.
func WithTLS(cfg *tls.Config) ListenOption {
	return func(o *listenOpts) { o.tlsConfig = cfg }
}

// WithAPIKeys configures the set of API keys this broker will accept
// in the wire handshake. SDK clients send their key via
// `holocronnet.WithAPIKey(...)`. Empty list disables authentication.
//
// Equivalent to WithAuthVerifier(auth.NewAPIKeyVerifier(keys...)) and
// preserved for the legacy bearer-token deployment shape; new
// deployments should use WithAuthVerifier with an Ed25519Verifier
// (signed JWTs).
func WithAPIKeys(keys ...string) ListenOption {
	return func(o *listenOpts) { o.apiKeys = keys }
}

// WithAuthVerifier installs an auth.TokenVerifier on the wire
// listener. The verifier is consulted once per connection at
// handshake; a credential it rejects fails the connection with
// StatusUnauthorized before any other RPC runs.
//
// Cannot be combined with WithAPIKeys — supply one or the other. When
// neither is set, the listener defaults to AnonymousVerifier (every
// handshake admits, every Principal is Anonymous).
func WithAuthVerifier(v auth.TokenVerifier) ListenOption {
	return func(o *listenOpts) { o.verifier = v }
}

// Quota is re-exported from the internal server package so callers
// can build per-key quota maps without importing internal/.
type Quota = server.Quota

// WithQuotas applies per-API-key produce-bandwidth limits. Each
// authenticated produce request decrements its key's token bucket by
// the payload size; an exhausted bucket fails the request with
// StatusRateLimited until tokens replenish at Quota.BytesPerSec.
//
// Keys without an entry in the map are unlimited. Quotas only fire on
// authenticated connections — a broker without WithAPIKeys treats
// every connection as anonymous and applies no quota.
func WithQuotas(quotas map[string]Quota) ListenOption {
	return func(o *listenOpts) { o.quotas = quotas }
}

// WithAccountQuotas applies produce- and fetch-bandwidth limits keyed
// by the authenticated Principal's holocron.account claim. All
// connections sharing an account share the budget — the natural
// shape for a multi-tenant deployment where a tenant provisions
// multiple service tokens.
//
// Runs in addition to WithQuotas: a request must pass both limiters
// to proceed. An empty account (operator / no-auth) matches no entry
// and is not rate-limited by this axis.
func WithAccountQuotas(quotas map[string]Quota) ListenOption {
	return func(o *listenOpts) { o.accountQuotas = quotas }
}

// AccountLimits is re-exported from the internal server package so
// callers can build per-account resource caps without importing
// internal/. A zero field means "unlimited on that axis."
type AccountLimits = server.AccountLimits

// WithAudit wires ADR-0018 audit emission into the broker's wire
// surface. emitter handles the low-volume topic.* events directly;
// aggregator folds the hot message.* path into per-window events
// (ADR-0006 §3). Nil arguments are safe — a nil emitter discards
// topic events, a nil aggregator makes the hot path a no-op. The
// composition root (cmd/holocrond) derives both from
// HOLOCRON_AUDIT_DSN + HOLOCRON_AUDIT_WINDOW_MS +
// HOLOCRON_AUDIT_WINDOW_MESSAGES.
func WithAudit(emitter audit.Emitter, aggregator *audit.Aggregator) ListenOption {
	return func(o *listenOpts) {
		o.auditEmitter = emitter
		o.auditAggregator = aggregator
	}
}

// WithTenantStatusChecker wires the ADR-0006 §6 subscription-state
// gate into the handshake path. A nil Checker is a no-op — the
// server admits every authenticated handshake as before. Operator-
// mode connections (empty Principal.Account) also bypass regardless.
// Composition root derives the checker from the same pool as audit
// + provisioning so one DSN drives every portal-adjacent surface.
func WithTenantStatusChecker(c tenantstatus.Checker) ListenOption {
	return func(o *listenOpts) { o.tenantStatus = c }
}

// WithAccountLimits caps how much capacity a tenant account can own.
// Enforcement fires at CreateTopic: the server counts the caller
// account's existing topics and sums their partitions, and rejects
// the request with StatusForbidden when the proposed create would
// push either count past its cap.
//
// Accounts absent from the map are unlimited. An empty account
// (operator / no-auth) matches no entry and is unaffected.
func WithAccountLimits(limits map[string]AccountLimits) ListenOption {
	return func(o *listenOpts) { o.accountLimits = limits }
}

// Listen starts a network listener on addr (":9092", ":0", etc.) so
// remote producers and consumers can connect. The listener runs until
// the Broker is Closed. Returns the bound address — useful when addr
// was ":0" so callers know which port the OS chose.
func (b *Broker) Listen(addr string, opts ...ListenOption) (string, error) {
	cfg := listenOpts{}
	for _, o := range opts {
		o(&cfg)
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return "", errors.New("embed: broker is closed")
	}
	if b.srv != nil {
		b.mu.Unlock()
		return "", errors.New("embed: already listening")
	}
	srv := server.New(b.core)
	if b.queues != nil {
		srv.SetQueueManager(b.queues)
	}
	if b.pubsub != nil {
		// 256 buffered messages per subscription is the slice-4
		// default — a slow consumer loses messages above that
		// cap with a counted drop. ADR-0011 opt-in promotion
		// to the durable tier lives in M3.
		srv.SetPubSubRouter(b.pubsub, 256, &b.pubsubDropped)
		if b.sessions != nil {
			srv.SetSessionStore(b.sessions)
		}
	}
	switch {
	case cfg.verifier != nil && len(cfg.apiKeys) > 0:
		b.mu.Unlock()
		return "", errors.New("embed: WithAPIKeys and WithAuthVerifier are mutually exclusive")
	case cfg.verifier != nil:
		srv.SetVerifier(cfg.verifier)
		// Auth-required mode: install a deny-by-default authorizer so
		// JWT scopes (holocron.scopes) actually gate produce / consume.
		// Without this the broker authenticates but admits everything,
		// which is the behaviour PR 1 of the ACL wave was designed to
		// close. Operators who want the legacy admit-all behaviour
		// despite a verifier being set can override via the (future)
		// WithAuthorizer option.
		srv.SetAuthorizer(auth.ScopeAuthorizer{})
	case len(cfg.apiKeys) > 0:
		srv.SetAPIKeys(cfg.apiKeys)
	}
	if len(cfg.quotas) > 0 {
		srv.SetQuotas(cfg.quotas)
	}
	if len(cfg.accountQuotas) > 0 {
		srv.SetAccountQuotas(cfg.accountQuotas)
	}
	if len(cfg.accountLimits) > 0 {
		srv.SetAccountLimits(cfg.accountLimits)
	}
	// Wire audit after every other server knob so a mis-ordered
	// SetAudit cannot end up shadowed by a later setter. Safe with
	// nil arguments — the server handles both the no-emitter and
	// no-aggregator cases gracefully.
	if cfg.auditEmitter != nil || cfg.auditAggregator != nil {
		srv.SetAudit(cfg.auditEmitter, cfg.auditAggregator)
	}
	if cfg.tenantStatus != nil {
		srv.SetTenantStatusChecker(cfg.tenantStatus)
	}
	b.srv = srv
	b.mu.Unlock()

	var srvOpts []server.ListenOption
	if cfg.tlsConfig != nil {
		srvOpts = append(srvOpts, server.WithTLS(cfg.tlsConfig))
	}
	netAddr, err := srv.Listen(addr, srvOpts...)
	if err != nil {
		b.mu.Lock()
		b.srv = nil
		b.mu.Unlock()
		return "", err
	}
	return netAddr.String(), nil
}

// Close releases resources held by the embedded broker.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	stopRet := b.stopRet
	doneCh := b.retDoneCh
	stopSess := b.stopSessionSweep
	sessDone := b.sessionSweepDoneCh
	b.mu.Unlock()

	if stopRet != nil {
		stopRet()
		<-doneCh
	}
	if stopSess != nil {
		stopSess()
		<-sessDone
	}
	b.stopActivityEmitter()

	var firstErr error
	// Persist the session table before dropping connections so a
	// reconnecting client finds its identity on next startup. No-op
	// when sessionsPath is empty (NewMemory).
	if b.sessionsPath != "" && b.sessions != nil {
		if err := b.sessions.Save(b.sessionsPath); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if b.metricsSrv != nil {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := b.metricsSrv.Shutdown(shutCtx); err != nil && firstErr == nil {
			firstErr = err
		}
		shutCancel()
	}
	if b.adminSrv != nil {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := b.adminSrv.Shutdown(shutCtx); err != nil && firstErr == nil {
			firstErr = err
		}
		shutCancel()
	}
	if b.srv != nil {
		if err := b.srv.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if b.mqttListener != nil {
		if err := b.mqttListener.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if b.cluster != nil {
		if err := b.cluster.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := b.transport.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := b.store.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (b *Broker) runRetention(ctx context.Context, tick time.Duration) {
	defer close(b.retDoneCh)
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// Discarded deliberately: this is a background sweeper with
			// no logger wired, and a failed pass is retried on the next
			// tick. FlushRetention returns the same error so a test can
			// assert on it.
			_ = b.sweepRetention()
		}
	}
}

// FlushRetention runs one retention and compaction pass immediately,
// bypassing the ticker, and returns the first error it hit.
//
// Intended for tests that need to observe a single pass. Measuring a
// partition directory before a sweep is impossible while a ticker is
// running — the sweep the measurement is supposed to precede may
// already have happened — so tests pass a non-positive
// WithRetentionInterval and drive the sweeper from here. Callers of the
// public API should rely on the background ticker.
//
// Returns nil on a broker with no sweeper settings enabled.
func (b *Broker) FlushRetention() error {
	if b.sweepRetention == nil {
		return nil
	}
	return b.sweepRetention()
}

// sweepOnce runs one full pass: age-based retention, size-based
// retention (global and per-account), then compaction. Returns the
// first error; a later stage still runs so one failing cap does not
// starve compaction forever.
func (b *Broker) sweepOnce(retention time.Duration, retentionBytes int64,
	accountCaps map[string]int64, compactionEnabled bool) error {
	fs, ok := b.store.(*storage.FileStore)
	if !ok {
		return nil
	}
	var firstErr error
	// keep records the first real failure. context.Canceled is a normal
	// shutdown signal, not a sweep failure, so it is not reported.
	keep := func(stage string, err error) {
		if err == nil || errors.Is(err, context.Canceled) {
			return
		}
		if firstErr == nil {
			firstErr = fmt.Errorf("%s: %w", stage, err)
		}
	}

	if retention > 0 {
		keep("retention", fs.EnforceRetention(retention))
	}
	if retentionBytes > 0 || len(accountCaps) > 0 {
		keep("size retention", fs.EnforceSizeRetentionPerPartition(
			b.sizeRetentionCapFn(retentionBytes, accountCaps)))
	}
	if compactionEnabled {
		keep("compaction", fs.CompactPartitions(b.topicCompactedPred()))
	}
	return firstErr
}

// topicCompactedPred resolves whether a given partition's topic has
// Compacted:true. Used by the retention sweeper to scope the
// compaction pass to opted-in topics. Unknown topics (deleted
// mid-tick) resolve to false — safe default.
func (b *Broker) topicCompactedPred() func(proto.PartitionRef) bool {
	return func(ref proto.PartitionRef) bool {
		cfg, err := b.registry.Get(ref.Topic)
		if err != nil {
			return false
		}
		return cfg.Compacted
	}
}

// sizeRetentionCapFn builds the per-partition cap resolver used by
// the retention sweeper. Per-account caps take precedence over the
// global cap when the partition's owning account appears in the
// account map; otherwise the global cap applies. Returns 0 to mean
// "no cap on this partition" — matches FileStore's convention.
func (b *Broker) sizeRetentionCapFn(global int64, accountCaps map[string]int64) func(proto.PartitionRef) int64 {
	if len(accountCaps) == 0 {
		return func(proto.PartitionRef) int64 { return global }
	}
	return func(ref proto.PartitionRef) int64 {
		cfg, err := b.registry.Get(ref.Topic)
		if err != nil {
			return global
		}
		if cap, ok := accountCaps[cfg.Account]; ok {
			return cap
		}
		return global
	}
}
