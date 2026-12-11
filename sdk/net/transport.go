// Package net is the network implementation of sdk.Transport. It speaks
// the wire protocol defined in proto/wire.go.
//
// One Transport holds a long-lived TCP connection used for produce,
// metadata, commit, and Subscribe (long-poll Fetch) calls. The
// connection multiplexes requests via wire v11's per-frame reqID:
// a writer goroutine serializes writes while a reader goroutine
// demuxes responses back to waiting callers, so long-poll Fetches
// no longer block other RPCs. Subscribe used to dial a dedicated
// connection per partition — a necessary workaround before the
// pipelining stack landed; the shared-connection design replaced
// that in the consumer-side-pipelined-fetch refactor.
package net

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	stdnet "net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jedi-knights/holocron/proto"
	"github.com/jedi-knights/holocron/sdk"
)

// fetchMaxWait controls the per-Fetch long-poll window in milliseconds.
const fetchMaxWaitMs = 1000

// fetchBatchSize is the per-Fetch record cap requested from the broker.
const fetchBatchSize = 256

// subscribeBuffer sizes the per-partition output channel returned to the
// SDK Consumer.
const subscribeBuffer = 256

// Transport is a network sdk.Transport.
type Transport struct {
	addr             string
	dialTimeout      time.Duration
	tlsConfig        *tls.Config
	credentialSource sdk.CredentialSource
	clientID         string

	mu         sync.Mutex
	rpc        *connection // shared connection for unary RPCs (produce, metadata, commit, create)
	hb         *connection // dedicated connection for long-poll Heartbeat calls
	codec      proto.Codec
	codecLevel uint8 // LZ4 level: 0 = fast, 1..9 = HC at that level
	closed     bool

	subWG     sync.WaitGroup
	subCancel []context.CancelFunc
}

// SetCompression configures the wire-level compression codec applied to
// every PublishBatch this Transport sends. Producers call this via a
// type assertion when their WithCompression option is set.
func (t *Transport) SetCompression(c proto.Codec) {
	t.mu.Lock()
	t.codec = c
	t.mu.Unlock()
}

// SetCompressionLevel sets the LZ4 compression level for outgoing
// PublishBatch payloads. 0 picks the fast LZ4 compressor (default);
// 1..9 use LZ4-HC at that level for higher ratio at higher CPU
// cost. The wire format is identical for both variants. Only
// effective when SetCompression has selected CodecLZ4.
func (t *Transport) SetCompressionLevel(level uint8) {
	t.mu.Lock()
	t.codecLevel = level
	t.mu.Unlock()
}

// Option configures a Transport.
type Option func(*Transport)

// WithDialTimeout sets the per-dial timeout.
func WithDialTimeout(d time.Duration) Option {
	return func(t *Transport) { t.dialTimeout = d }
}

// WithTLS uses TLS for every connection (RPC and subscription pumps).
// The supplied tls.Config is forwarded to crypto/tls; common cases are
// `&tls.Config{RootCAs: pool}` (server-cert verification) or
// `&tls.Config{InsecureSkipVerify: true}` (lab use only).
func WithTLS(cfg *tls.Config) Option {
	return func(t *Transport) { t.tlsConfig = cfg }
}

// WithCredential sends cred in the handshake on every new
// connection. The broker's configured TokenVerifier accepts or
// rejects the credential before any other RPC runs; an unknown
// credential yields StatusUnauthorized.
//
// Use sdk.JWTCredential / sdk.APIKeyCredential / sdk.LoadCredentialFile
// to construct cred, or build one directly:
//
//	holocronnet.WithCredential(sdk.Credential{
//	    Kind:  sdk.CredentialJWT,
//	    Bytes: token,
//	})
func WithCredential(cred sdk.Credential) Option {
	return func(t *Transport) { t.credentialSource = sdk.NewStaticCredentialSource(cred) }
}

// WithCredentialSource installs a dynamic credential source. The
// Transport calls source.Credential(ctx) at every new connection's
// handshake, so a short-lived token (OIDC access token, SPIFFE JWT,
// etc.) can be refreshed transparently as connections cycle. Use the
// sdk/oidc sub-package for the common OIDC client_credentials case.
//
// Mutually exclusive with WithCredential — the last option wins. If
// both are omitted, the handshake sends CredentialNone, which the
// broker accepts only when its verifier is AnonymousVerifier.
func WithCredentialSource(source sdk.CredentialSource) Option {
	return func(t *Transport) { t.credentialSource = source }
}

// WithClientID labels this Transport's connections with an advisory
// name the broker surfaces on its inspection API, so an operator
// looking at a list of connections can tell which service each one
// belongs to. A service name is the useful value: "orders-ingest",
// "billing-reconciler".
//
// It is not a credential and not an identity. The broker treats it as
// unverified client-asserted metadata and never uses it for an
// authorization decision — use WithCredential for that. Dial rejects a
// value longer than proto.MaxClientIDLen; leaving it unset sends a
// byte-identical handshake to one from an SDK that predates the field.
func WithClientID(id string) Option {
	return func(t *Transport) { t.clientID = id }
}

// Dial opens a network Transport to addr. The returned Transport is ready
// for use; the underlying connection is established lazily on the first
// RPC and reconnected on transport-level errors.
func Dial(addr string, opts ...Option) (*Transport, error) {
	t := &Transport{
		addr:        addr,
		dialTimeout: 5 * time.Second,
	}
	for _, opt := range opts {
		opt(t)
	}
	// Fail loudly here rather than letting the broker drop an
	// over-long clientID on decode: a silently-missing label is far
	// harder to diagnose from the operator's side than a dial error.
	if len(t.clientID) > proto.MaxClientIDLen {
		return nil, fmt.Errorf("net: clientID is %d bytes, max %d", len(t.clientID), proto.MaxClientIDLen)
	}
	return t, nil
}

// Compile-time check that *Transport satisfies sdk.Transport.
var _ sdk.Transport = (*Transport)(nil)

// Publish appends a record over the network.
func (t *Transport) Publish(ctx context.Context, p proto.PartitionRef, r proto.Record) (int64, error) {
	body, err := t.do(ctx, proto.OpProduce, proto.ProduceRequest{
		Topic:     p.Topic,
		Partition: p.Index,
		Record:    r,
	}.Encode())
	if err != nil {
		return 0, err
	}
	resp, err := proto.DecodeProduceResponse(body)
	if err != nil {
		return 0, err
	}
	return resp.Offset, nil
}

// PublishBatch sends N records in one wire frame. The server appends
// them in order; the response carries the offset of the first record.
// If SetCompression was called with a non-zero codec, the records
// portion of the request is compressed in transit.
func (t *Transport) PublishBatch(ctx context.Context, p proto.PartitionRef, records []proto.Record) (int64, error) {
	if len(records) == 0 {
		return 0, nil
	}
	t.mu.Lock()
	codec := t.codec
	level := t.codecLevel
	t.mu.Unlock()
	body, err := t.do(ctx, proto.OpProduceBatch, proto.ProduceBatchRequest{
		Topic:     p.Topic,
		Partition: p.Index,
		Codec:     codec,
		Level:     level,
		Records:   records,
	}.Encode())
	if err != nil {
		return 0, err
	}
	resp, err := proto.DecodeProduceBatchResponse(body)
	if err != nil {
		return 0, err
	}
	return resp.BaseOffset, nil
}

// Subscribe spawns a goroutine that long-polls Fetch on a dedicated
// connection and pumps records onto the returned channel.
func (t *Transport) Subscribe(ctx context.Context, p proto.PartitionRef, fromOffset int64) (<-chan proto.Record, <-chan error, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, nil, errors.New("net: transport is closed")
	}
	pumpCtx, cancel := context.WithCancel(ctx)
	t.subCancel = append(t.subCancel, cancel)
	t.subWG.Add(1)
	t.mu.Unlock()

	out := make(chan proto.Record, subscribeBuffer)
	errCh := make(chan error, 1)
	go t.subscribePump(pumpCtx, p, fromOffset, out, errCh)
	return out, errCh, nil
}

// subscribePump drives one Subscribe stream. On a protocol-level
// failure it pushes the error onto errCh before exiting; the records
// channel always closes via defer so the consumer can distinguish
// "stream ended" from "stream ended with error" by polling errCh.
//
// Uses the Transport's shared rpcConn rather than a dedicated
// connection — pipelined conn.call demultiplexes concurrent
// long-poll Fetches by wire v11 reqID, so one TCP connection carries
// every subscription a Consumer holds. On the broker side, serveConn
// spawns a handler goroutine per request so one partition's
// long-poll Fetch never blocks another's.
func (t *Transport) subscribePump(ctx context.Context, p proto.PartitionRef, fromOffset int64, out chan<- proto.Record, errCh chan<- error) {
	defer t.subWG.Done()
	defer close(out)
	defer close(errCh)

	cursor := fromOffset
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		conn, err := t.rpcConn(ctx)
		if err != nil {
			if ctx.Err() == nil {
				select {
				case errCh <- err:
				default:
				}
			}
			return
		}
		req := proto.FetchRequest{
			Topic:       p.Topic,
			Partition:   p.Index,
			FromOffset:  cursor,
			MaxRecords:  fetchBatchSize,
			MaxWaitMs:   fetchMaxWaitMs,
			AcceptCodec: proto.CodecLZ4,
		}
		body, err := conn.call(proto.OpFetch, req.Encode())
		if err != nil {
			if ctx.Err() == nil {
				// On a connection-level failure, drop the shared
				// conn so the next iteration dials fresh. Transient
				// read/write errors otherwise leave every waiting
				// caller stuck on a dead conn.
				t.dropRPC()
				select {
				case errCh <- err:
				default:
				}
			}
			return
		}
		resp, err := proto.DecodeFetchResponse(body)
		if err != nil {
			select {
			case errCh <- err:
			default:
			}
			return
		}
		for _, r := range resp.Records {
			select {
			case out <- r:
				cursor = r.Offset + 1
			case <-ctx.Done():
				return
			}
		}
	}
}

// Fetch returns up to maxRecords records from p starting at fromOffset.
// Synchronous — MaxWaitMs is zero so the broker returns whatever is
// available immediately (no long-poll). Satisfies sdk.Transport.Fetch.
func (t *Transport) Fetch(ctx context.Context, p proto.PartitionRef, fromOffset int64, maxRecords int32) ([]proto.Record, error) {
	if maxRecords <= 0 {
		return nil, nil
	}
	body, err := t.do(ctx, proto.OpFetch, proto.FetchRequest{
		Topic:       p.Topic,
		Partition:   p.Index,
		FromOffset:  fromOffset,
		MaxRecords:  maxRecords,
		MaxWaitMs:   0,
		AcceptCodec: proto.CodecLZ4,
	}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeFetchResponse(body)
	if err != nil {
		return nil, err
	}
	return resp.Records, nil
}

// Commit is a no-op through Stage 3 but still routes to the broker so
// future stages can light it up without an SDK change.
func (t *Transport) Commit(ctx context.Context, group string, p proto.PartitionRef, offset int64) error {
	_, err := t.do(ctx, proto.OpCommit, proto.CommitRequest{
		Group:     group,
		Topic:     p.Topic,
		Partition: p.Index,
		Offset:    offset,
	}.Encode())
	return err
}

// PartitionsFor reads a topic's partition count from the broker.
func (t *Transport) PartitionsFor(ctx context.Context, topic string) (int32, error) {
	body, err := t.do(ctx, proto.OpMetadata, proto.MetadataRequest{Topic: topic}.Encode())
	if err != nil {
		return 0, err
	}
	resp, err := proto.DecodeMetadataResponse(body)
	if err != nil {
		return 0, err
	}
	return resp.PartitionCount, nil
}

// CreateTopic registers a topic via the network. Satisfies
// sdk.Transport.CreateTopic. Returns sdk.ErrTopicExists when the
// broker reports StatusTopicExists so callers can distinguish the
// idempotent-create case from a real failure.
func (t *Transport) CreateTopic(ctx context.Context, spec sdk.TopicSpec) error {
	_, err := t.do(ctx, proto.OpCreateTopic, proto.CreateTopicRequest{
		Name:           spec.Name,
		PartitionCount: spec.PartitionCount,
		RetentionMs:    spec.RetentionMs,
		SegmentBytes:   spec.SegmentBytes,
		Compacted:      spec.Compacted,
	}.Encode())
	if err != nil && proto.IsStatus(err, proto.StatusTopicExists) {
		return sdk.ErrTopicExists
	}
	return err
}

// Member is a (id, addr) tuple returned by ClusterMembers. Mirrors
// proto.ClusterMember without dragging the wire-types into callers.
type Member struct {
	ID   string
	Addr string
}

// ClusterMembers asks the broker for the current Raft membership.
// Available on every node (followers don't redirect). Returns an
// empty slice when the broker isn't part of a cluster.
func (t *Transport) ClusterMembers(ctx context.Context) ([]Member, error) {
	body, err := t.do(ctx, proto.OpClusterMembers, proto.ClusterMembersRequest{}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeClusterMembersResponse(body)
	if err != nil {
		return nil, err
	}
	out := make([]Member, 0, len(resp.Members))
	for _, m := range resp.Members {
		out = append(out, Member{ID: m.ID, Addr: m.Addr})
	}
	return out, nil
}

// AddVoter requests the leader add a peer to the cluster. Followers
// surface StatusNotLeader and the SDK auto-redirects to the leader's
// wire address before retrying.
func (t *Transport) AddVoter(ctx context.Context, id, addr string) error {
	_, err := t.do(ctx, proto.OpAddVoter, proto.AddVoterRequest{ID: id, Addr: addr}.Encode())
	return err
}

// RemoveVoter requests the leader drop a peer from the cluster.
func (t *Transport) RemoveVoter(ctx context.Context, id string) error {
	_, err := t.do(ctx, proto.OpRemoveVoter, proto.RemoveVoterRequest{ID: id}.Encode())
	return err
}

// HighWater returns the next-to-be-appended offset for the partition.
// Mirrors inproc.Transport.HighWater so registry's bounded replay path
// works over the wire too.
func (t *Transport) HighWater(ctx context.Context, p proto.PartitionRef) (int64, error) {
	body, err := t.do(ctx, proto.OpHighWater, proto.HighWaterRequest{
		Topic:     p.Topic,
		Partition: p.Index,
	}.Encode())
	if err != nil {
		return 0, err
	}
	resp, err := proto.DecodeHighWaterResponse(body)
	if err != nil {
		return 0, err
	}
	return resp.HighWater, nil
}

// ListSegments returns the partition's segment manifest at snapshot
// time — base offsets and current (.log, .idx) sizes captured under
// the donor's mutex. Pairs with FetchSegmentChunk to ship a
// brand-new follower the donor's full state in bounded chunks.
func (t *Transport) ListSegments(ctx context.Context, p proto.PartitionRef) ([]proto.SegmentInfo, error) {
	body, err := t.do(ctx, proto.OpListSegments, proto.ListSegmentsRequest{
		Topic:     p.Topic,
		Partition: p.Index,
	}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeListSegmentsResponse(body)
	if err != nil {
		return nil, err
	}
	return resp.Segments, nil
}

// FetchSegmentChunk returns a byte range from one segment file.
// Returns an empty slice when offset is at or past the file's
// listed size — the chunked-read loop's terminator.
func (t *Transport) FetchSegmentChunk(ctx context.Context, p proto.PartitionRef, base int64, kind proto.SegmentKind, offset int64, maxBytes int32) ([]byte, error) {
	body, err := t.do(ctx, proto.OpFetchSegmentChunk, proto.FetchSegmentChunkRequest{
		Topic:     p.Topic,
		Partition: p.Index,
		Base:      base,
		Kind:      kind,
		Offset:    offset,
		MaxBytes:  maxBytes,
	}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeFetchSegmentChunkResponse(body)
	if err != nil {
		return nil, err
	}
	return resp.Bytes, nil
}

// UpdateTopicConfig changes the named topic's retention and
// segment-size settings. retentionMs and segmentBytes <= 0 mean
// "no change" so callers can adjust one knob at a time.
// Partition count is immutable.
func (t *Transport) UpdateTopicConfig(ctx context.Context, name string, retentionMs, segmentBytes int64) error {
	_, err := t.do(ctx, proto.OpUpdateTopicConfig, proto.UpdateTopicConfigRequest{
		Name:         name,
		RetentionMs:  retentionMs,
		SegmentBytes: segmentBytes,
	}.Encode())
	return err
}

// DeleteTopic removes the named topic and every record on it.
// Returns ErrTopicNotFound when the topic doesn't exist.
//
// Drop is destructive — all records and on-disk segment files are
// gone after the call returns. The inproc and net Transports both
// implement this so an embedded broker, in-process tests, and a
// remote broker behave identically.
func (t *Transport) DeleteTopic(ctx context.Context, name string) error {
	_, err := t.do(ctx, proto.OpDeleteTopic, proto.DeleteTopicRequest{Name: name}.Encode())
	return err
}

// ListTopics returns every topic the broker knows about. Order
// is unspecified. Replaces the probe-by-name workaround for
// `holocronctl topic list` since the broker now enumerates its
// registry directly.
func (t *Transport) ListTopics(ctx context.Context) ([]proto.TopicConfig, error) {
	body, err := t.do(ctx, proto.OpListTopics, proto.ListTopicsRequest{}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeListTopicsResponse(body)
	if err != nil {
		return nil, err
	}
	return resp.Topics, nil
}

// ClusterStatus reports the responding broker's Raft leader view:
// its own node ID, whether it currently holds leadership, and the
// leader it last observed. An empty NodeID signals the broker
// isn't part of a cluster.
func (t *Transport) ClusterStatus(ctx context.Context) (proto.ClusterStatusResponse, error) {
	body, err := t.do(ctx, proto.OpClusterStatus, proto.ClusterStatusRequest{}.Encode())
	if err != nil {
		return proto.ClusterStatusResponse{}, err
	}
	return proto.DecodeClusterStatusResponse(body)
}

// ListGroups returns a summary of every consumer group registered
// with the broker's group manager. Returns an empty slice on a
// broker that has no group manager (e.g., a non-clustered Stage 1
// broker).
func (t *Transport) ListGroups(ctx context.Context) ([]proto.GroupSummary, error) {
	body, err := t.do(ctx, proto.OpListGroups, proto.ListGroupsRequest{}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeListGroupsResponse(body)
	if err != nil {
		return nil, err
	}
	return resp.Groups, nil
}

// DescribeGroup returns per-member partition assignments for the
// named consumer group. Returns an error wrapping
// proto.StatusUnknownMember when the group doesn't exist.
func (t *Transport) DescribeGroup(ctx context.Context, group string) (proto.DescribeGroupResponse, error) {
	body, err := t.do(ctx, proto.OpDescribeGroup, proto.DescribeGroupRequest{Group: group}.Encode())
	if err != nil {
		return proto.DescribeGroupResponse{}, err
	}
	return proto.DecodeDescribeGroupResponse(body)
}

// ListGroupOffsets returns each (topic, partition, committed,
// high-water) entry for the named group. The lag is HighWater -
// Committed; the broker emits the raw pair so a CLI can decide
// whether to display lag, raw values, or both. An unknown group
// returns an empty slice rather than an error — committed-offset
// state outlives the in-memory group registration.
func (t *Transport) ListGroupOffsets(ctx context.Context, group string) ([]proto.GroupOffsetEntry, error) {
	body, err := t.do(ctx, proto.OpListGroupOffsets, proto.ListGroupOffsetsRequest{Group: group}.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := proto.DecodeListGroupOffsetsResponse(body)
	if err != nil {
		return nil, err
	}
	return resp.Entries, nil
}

// DeleteGroup drops the named consumer group from the broker and
// clears every committed offset under it. Returns an error wrapping
// proto.StatusUnknownMember when the group has no in-memory
// registration AND no committed offsets — operator scripts that
// want idempotency can squelch on that status.
func (t *Transport) DeleteGroup(ctx context.Context, group string) error {
	_, err := t.do(ctx, proto.OpDeleteGroup, proto.DeleteGroupRequest{Group: group}.Encode())
	return err
}

// EnsureTopic creates the topic if it doesn't exist, returning nil if a
// topic by that name already exists. Matches the inproc.Transport
// semantic so connect can auto-create coordination topics regardless of
// whether the worker talks to a local or networked broker.
//
// Detection of "already exists" is by ProtocolError.Status; the
// substring fallback covers older brokers that don't yet emit
// StatusTopicExists.
func (t *Transport) EnsureTopic(ctx context.Context, name string, partitions int32) error {
	if partitions <= 0 {
		partitions = 1
	}
	err := t.CreateTopic(ctx, sdk.TopicSpec{Name: name, PartitionCount: partitions})
	if err == nil {
		return nil
	}
	if errors.Is(err, sdk.ErrTopicExists) {
		return nil
	}
	var pe *proto.ProtocolError
	if errors.As(err, &pe) && pe.Status == proto.StatusTopicExists {
		return nil
	}
	if strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return err
}

// JoinGroup signs the caller into a consumer group over the wire.
func (t *Transport) JoinGroup(ctx context.Context, group, memberID string, topics []string) (sdk.JoinResult, error) {
	body, err := t.do(ctx, proto.OpJoinGroup, proto.JoinGroupRequest{
		Group:    group,
		MemberID: memberID,
		Topics:   topics,
	}.Encode())
	if err != nil {
		return sdk.JoinResult{}, err
	}
	resp, err := proto.DecodeJoinGroupResponse(body)
	if err != nil {
		return sdk.JoinResult{}, err
	}
	out := sdk.JoinResult{
		MemberID:    resp.MemberID,
		Generation:  resp.Generation,
		Assignments: make([]sdk.Assignment, 0, len(resp.Assignments)),
	}
	for _, a := range resp.Assignments {
		out.Assignments = append(out.Assignments, sdk.Assignment{
			Partition:       proto.PartitionRef{Topic: a.Topic, Index: a.Partition},
			CommittedOffset: a.CommittedOffset,
		})
	}
	return out, nil
}

// Heartbeat reports liveness over the wire. When maxWait > 0 the
// request carries a non-zero MaxWaitMs, signalling the broker to
// hold the response open for up to that duration and return
// immediately on rebalance — the network long-poll path. The SDK's
// per-call deadline is extended to maxWait + a small slack so the
// transport doesn't fire its own timeout before the server answers.
// RebalanceNeeded is also returned when the broker responds with
// StatusRebalanceNeeded.
//
// Long-poll heartbeats route through a dedicated heartbeat
// connection rather than the shared RPC connection. Holding the
// shared connection's send/receive mutex for the duration of the
// long-poll would serialize every other RPC behind it; a separate
// conn lets producers and other consumers proceed concurrently.
func (t *Transport) Heartbeat(ctx context.Context, group, memberID string, generation int32, maxWait time.Duration) (sdk.HeartbeatResult, error) {
	encoded := proto.HeartbeatRequest{
		Group:      group,
		MemberID:   memberID,
		Generation: generation,
		MaxWaitMs:  int32(maxWait / time.Millisecond),
	}.Encode()

	var (
		body []byte
		err  error
	)
	if maxWait > 0 {
		callCtx, cancel := context.WithTimeout(ctx, maxWait+heartbeatLongPollSlack)
		body, err = t.heartbeatCall(callCtx, proto.OpHeartbeat, encoded)
		cancel()
	} else {
		body, err = t.do(ctx, proto.OpHeartbeat, encoded)
	}
	if err != nil {
		if proto.IsStatus(err, proto.StatusRebalanceNeeded) {
			return sdk.HeartbeatResult{RebalanceNeeded: true}, nil
		}
		return sdk.HeartbeatResult{}, err
	}
	resp, err := proto.DecodeHeartbeatResponse(body)
	if err != nil {
		return sdk.HeartbeatResult{}, err
	}
	return sdk.HeartbeatResult{RebalanceNeeded: resp.RebalanceNeeded}, nil
}

// heartbeatCall sends payload on the dedicated heartbeat connection,
// dialing it lazily on first use. On a transport-level failure the
// conn is dropped so the next call dials fresh.
//
// If ctx is cancelled mid-call (e.g. consumer Close cancels the
// heartbeat goroutine), the connection is closed so the in-flight
// blocking read aborts immediately rather than running out the
// long-poll deadline.
func (t *Transport) heartbeatCall(ctx context.Context, op proto.OpCode, payload []byte) ([]byte, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, errors.New("net: transport is closed")
	}
	conn := t.hb
	t.mu.Unlock()

	if conn == nil {
		fresh, err := t.dialAndHandshake(ctx)
		if err != nil {
			return nil, err
		}
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			_ = fresh.close()
			return nil, errors.New("net: transport is closed")
		}
		if t.hb == nil {
			t.hb = fresh
			conn = fresh
		} else {
			// A concurrent Heartbeat already won the dial race.
			conn = t.hb
			_ = fresh.close()
		}
		t.mu.Unlock()
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			t.mu.Lock()
			if t.hb == conn {
				t.hb = nil
			}
			t.mu.Unlock()
			_ = conn.close()
		case <-done:
		}
	}()

	body, err := conn.call(op, payload)
	close(done)
	if err == nil {
		return body, nil
	}
	var pe *proto.ProtocolError
	if errors.As(err, &pe) {
		return nil, err
	}
	// Transport-level failure — drop the heartbeat conn so the next
	// call redials. (The watcher goroutine may have already done so
	// if ctx was cancelled; the second drop is a no-op.)
	t.mu.Lock()
	if t.hb == conn {
		t.hb = nil
	}
	t.mu.Unlock()
	_ = conn.close()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, err
}

// heartbeatLongPollSlack pads the transport-side deadline beyond the
// server-side max-wait so a heartbeat that completes near its
// deadline isn't aborted by the SDK before the response can land.
const heartbeatLongPollSlack = 500 * time.Millisecond

// LeaveGroup deregisters memberID over the wire.
func (t *Transport) LeaveGroup(ctx context.Context, group, memberID string) error {
	_, err := t.do(ctx, proto.OpLeaveGroup, proto.LeaveGroupRequest{
		Group:    group,
		MemberID: memberID,
	}.Encode())
	return err
}

// Sync requests durable persistence of the partition over the wire.
func (t *Transport) Sync(ctx context.Context, p proto.PartitionRef) error {
	_, err := t.do(ctx, proto.OpSync, proto.SyncRequest{
		Topic:     p.Topic,
		Partition: p.Index,
	}.Encode())
	return err
}

// Close closes the shared connection and cancels every active
// subscription pump, then waits for all pumps to return.
func (t *Transport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	rpc := t.rpc
	hb := t.hb
	cancels := t.subCancel
	t.rpc = nil
	t.hb = nil
	t.subCancel = nil
	t.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	if rpc != nil {
		_ = rpc.close()
	}
	if hb != nil {
		_ = hb.close()
	}
	t.subWG.Wait()
	return nil
}

// do sends a unary RPC on the shared connection, reconnecting if needed.
func (t *Transport) do(ctx context.Context, op proto.OpCode, payload []byte) ([]byte, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, errors.New("net: transport is closed")
	}
	t.mu.Unlock()

	for attempt := range 4 {
		conn, err := t.rpcConn(ctx)
		if err != nil {
			return nil, err
		}
		body, err := conn.call(op, payload)
		if err == nil {
			return body, nil
		}
		var pe *proto.ProtocolError
		if errors.As(err, &pe) {
			// Cluster mode: redirect to the leader and retry. The
			// broker puts the leader's address in the error message.
			if pe.Status == proto.StatusNotLeader && pe.Message != "" {
				t.redirectTo(pe.Message)
				continue
			}
			return nil, err
		}
		// On a transport-level error, drop the connection and retry once.
		t.dropRPC()
		if attempt == 3 {
			return nil, fmt.Errorf("net: opcode 0x%02x: %w", byte(op), err)
		}
	}
	return nil, errors.New("net: opcode redirected too many times")
}

// redirectTo points the shared RPC connection at a new address. Used when
// the broker reports StatusNotLeader; the caller's next call will dial
// the leader instead.
func (t *Transport) redirectTo(addr string) {
	t.mu.Lock()
	t.addr = addr
	rpc := t.rpc
	t.rpc = nil
	t.mu.Unlock()
	if rpc != nil {
		_ = rpc.close()
	}
}

func (t *Transport) rpcConn(ctx context.Context) (*connection, error) {
	t.mu.Lock()
	if t.rpc != nil {
		c := t.rpc
		t.mu.Unlock()
		return c, nil
	}
	t.mu.Unlock()

	conn, err := t.dialAndHandshake(ctx)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = conn.close()
		return nil, errors.New("net: transport is closed")
	}
	if t.rpc != nil {
		// Lost the race — another goroutine dialed first.
		_ = conn.close()
		conn = t.rpc
	} else {
		t.rpc = conn
	}
	t.mu.Unlock()
	return conn, nil
}

func (t *Transport) dropRPC() {
	t.mu.Lock()
	c := t.rpc
	t.rpc = nil
	t.mu.Unlock()
	if c != nil {
		_ = c.close()
	}
}

func (t *Transport) dialAndHandshake(ctx context.Context) (*connection, error) {
	// Fetch the credential FIRST, before dialing — a source that
	// needs an upstream fetch (OIDC token endpoint) should fail
	// without consuming a TCP connection we'd then have to close.
	var cred sdk.Credential
	if t.credentialSource != nil {
		var err error
		cred, err = t.credentialSource.Credential(ctx)
		if err != nil {
			return nil, fmt.Errorf("net: fetch credential: %w", err)
		}
	}

	d := stdnet.Dialer{Timeout: t.dialTimeout}
	var raw stdnet.Conn
	var err error
	if t.tlsConfig != nil {
		td := tls.Dialer{NetDialer: &d, Config: t.tlsConfig}
		raw, err = td.DialContext(ctx, "tcp", t.addr)
	} else {
		raw, err = d.DialContext(ctx, "tcp", t.addr)
	}
	if err != nil {
		return nil, fmt.Errorf("net: dial %s: %w", t.addr, err)
	}
	c := newConnection(raw, cred, t.clientID)
	if err := c.handshake(); err != nil {
		_ = c.close()
		return nil, err
	}
	c.startReader()
	return c, nil
}

// connection is a single TCP connection to the broker with a
// dedicated reader goroutine that demultiplexes responses back to
// their callers by reqID. Multiple goroutines can have call() in
// flight concurrently; the writer side serializes writes while the
// reader side parks waiters in a pending map and fans responses
// back on per-call result channels.
type connection struct {
	conn       stdnet.Conn
	r          *bufio.Reader
	w          *bufio.Writer
	credential sdk.Credential
	// clientID is the advisory label sent on the handshake. Immutable
	// for the connection's lifetime; empty means "not supplied", which
	// omits the field from the encoded handshake entirely.
	clientID string

	// writeMu serializes writes to w AND the nextReqID counter so
	// that each caller gets a unique monotonic reqID and the write
	// of (hdr, payload) is atomic on the wire. It does NOT hold
	// through the response — the reader goroutine demuxes.
	writeMu   sync.Mutex
	nextReqID uint32

	// pendingMu guards pending.
	pendingMu sync.Mutex
	pending   map[uint32]*pendingCall

	// readerDone closes when readLoop exits. readerErr holds the
	// terminal error (nil if close() was called cleanly). Callers
	// that race Close against a call see the same error every
	// subsequent call would see.
	readerDone chan struct{}
	readerErr  atomic.Pointer[error]
	closedOnce sync.Once
}

// pendingCall is one caller waiting in the pending map. result is
// buffered to one so the reader goroutine never blocks delivering.
type pendingCall struct {
	op     proto.OpCode
	result chan responseResult
}

// pendingCallPool recycles pendingCall + its result channel so the
// synchronous-RPC hot path (Publish, Fetch, Commit, etc.) does not
// pay for a chan allocation per call. Safe because by the time a call
// returns, its pendingCall is already removed from connection.pending
// — the reader cannot deliver to a pooled entry that another caller
// has checked back out.
var pendingCallPool = sync.Pool{
	New: func() any {
		return &pendingCall{result: make(chan responseResult, 1)}
	},
}

// responseResult is what the reader delivers per pending call.
type responseResult struct {
	body []byte
	err  error
}

func newConnection(raw stdnet.Conn, credential sdk.Credential, clientID string) *connection {
	return &connection{
		conn:       raw,
		r:          bufio.NewReader(raw),
		w:          bufio.NewWriter(raw),
		credential: credential,
		clientID:   clientID,
		pending:    make(map[uint32]*pendingCall),
		readerDone: make(chan struct{}),
	}
}

func (c *connection) handshake() error {
	// Handshake runs BEFORE the reader goroutine starts — a plain
	// synchronous Write + Read so a failed handshake doesn't need to
	// tear down a reader loop. Caller (dialAndHandshake) invokes
	// startReader() after a successful handshake.
	hs := proto.HandshakeRequest{
		Version:        proto.WireVersion,
		CredentialKind: c.credential.Kind,
		Credential:     c.credential.Bytes,
		ClientID:       c.clientID,
	}
	body := hs.Encode()
	// Handshake uses reqID=0 by convention — the broker doesn't echo
	// a reqID that pre-dates the connection's first call.
	if err := proto.WriteFrame(c.w, proto.OpHandshake, 0, body); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}
	_, resp, err := proto.ReadResponse(c.r, proto.OpHandshake)
	if err != nil {
		return err
	}
	if len(resp) == 0 || resp[0] != proto.WireVersion {
		return fmt.Errorf("net: server reported unexpected wire version: %v", resp)
	}
	return nil
}

// startReader launches the demultiplex goroutine. Called by
// dialAndHandshake after a successful handshake.
func (c *connection) startReader() {
	go c.readLoop()
}

// readLoop reads frames off the connection and fans each response
// back to the caller parked in the pending map. It exits when
// ReadFrame errors (connection closed or wire corruption) — every
// outstanding caller is failed with that error, and so is every
// future caller via readerErr.
func (c *connection) readLoop() {
	defer close(c.readerDone)
	for {
		op, reqID, body, err := proto.ReadFrame(c.r)
		if err != nil {
			c.failAllPending(err)
			return
		}
		c.pendingMu.Lock()
		call, ok := c.pending[reqID]
		if ok {
			delete(c.pending, reqID)
		}
		c.pendingMu.Unlock()
		if !ok {
			// Orphan response — either the caller already timed out
			// and bailed, or wire corruption produced a reqID we
			// never sent. Nothing to deliver to; the next frame
			// might be fine.
			continue
		}
		if op != call.op {
			call.result <- responseResult{err: fmt.Errorf("net: response opcode mismatch (got 0x%02x, want 0x%02x) — wire corruption", byte(op), byte(call.op))}
			continue
		}
		rest, perr := proto.ParseResponsePayload(body)
		call.result <- responseResult{body: rest, err: perr}
	}
}

// failAllPending resolves every registered pending call with err,
// then stores err as the terminal readerErr so subsequent call()
// invocations return immediately rather than registering ghosts.
func (c *connection) failAllPending(err error) {
	c.readerErr.Store(&err)
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	for reqID, call := range c.pending {
		call.result <- responseResult{err: err}
		delete(c.pending, reqID)
	}
}

func (c *connection) call(op proto.OpCode, payload []byte) ([]byte, error) {
	// Short-circuit if the reader has already terminated — avoids
	// registering a pending entry that would never fire.
	if p := c.readerErr.Load(); p != nil {
		return nil, *p
	}
	call := pendingCallPool.Get().(*pendingCall)
	call.op = op

	c.writeMu.Lock()
	c.nextReqID++
	reqID := c.nextReqID
	// Register BEFORE the write so the reader never sees a response
	// whose reqID isn't yet in the map. (The reader blocks on
	// ReadFrame; it can't deliver a response the broker hasn't sent.
	// The broker can't send a response to a request it hasn't read.
	// So the pending-entry/write-frame ordering is fine either way,
	// but registering first keeps the invariant easy to read.)
	c.pendingMu.Lock()
	c.pending[reqID] = call
	c.pendingMu.Unlock()
	err := proto.WriteFrame(c.w, op, reqID, payload)
	if err == nil {
		err = c.w.Flush()
	}
	c.writeMu.Unlock()
	if err != nil {
		c.pendingMu.Lock()
		delete(c.pending, reqID)
		c.pendingMu.Unlock()
		// Error path: the reader may have already taken ownership of
		// this reqID before our delete, in which case it will deliver
		// to call.result after we return. Letting the call be GC'd
		// avoids a race where a pooled entry receives a stale value.
		return nil, err
	}

	res := <-call.result
	pendingCallPool.Put(call)
	return res.body, res.err
}

// close shuts the connection down and waits for the reader goroutine
// to drain every pending caller. Idempotent.
func (c *connection) close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	var err error
	c.closedOnce.Do(func() {
		err = c.conn.Close()
		// readLoop closes readerDone after draining pending. If
		// startReader was never called (handshake failure teardown),
		// readerDone is still open — don't wait in that case.
		select {
		case <-c.readerDone:
		default:
			// Reader was never started. Fail any pending (none, but
			// be safe) with a closed-network error.
			stub := fmt.Errorf("net: connection closed before reader started")
			c.failAllPending(stub)
		}
	})
	// If close() is called after the reader has exited, readerDone
	// is already closed; the select above returned immediately.
	return err
}
