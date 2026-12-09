package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"

	"github.com/jedi-knights/holocron/broker/internal/events"
	"github.com/jedi-knights/holocron/broker/internal/metrics"
	"github.com/jedi-knights/holocron/broker/internal/storage"
	"github.com/jedi-knights/holocron/broker/internal/topic"
	"github.com/jedi-knights/holocron/proto"
)

// FSM is the Raft state machine for a holocron broker. Apply translates
// committed Raft log entries into operations on the local Store and
// Registry. Two-thirds of the broker's state ends up in the FSM:
// partition data (records), and topic metadata.
//
// Consumer-group offsets are deliberately *not* replicated through Raft
// in Stage 5 — they keep their JSON-file persistence. The Kafka trick of
// using an internal compacted topic for offsets is the natural follow-on
// once the FSM is in place; tracked in TODO.md.
type FSM struct {
	store    storage.Store
	registry *topic.Registry

	mu sync.RWMutex
	// notifier wakes long-poll Fetch waiters when applyAppend commits
	// a record. Set by SetAppendNotifier after the broker is wired up
	// (chicken-and-egg: broker needs the cluster, cluster/FSM needs
	// the broker). Nil-safe — no notification fires if unset.
	notifier AppendNotifier
	// metrics bumps holocron_fsm_apply_errors_total when a
	// raft-committed command fails to apply locally. On followers
	// this is the only visible signal that the local state has
	// diverged from the committed log — raft does not retry.
	// Nil-safe; set via SetMetrics after construction.
	metrics *metrics.Registry
	// events fires topic.created / topic.updated / topic.deleted
	// on every node after the FSM applies the matching command.
	// Followers emit alongside leaders so a /events subscriber on
	// any node sees the state change. Nil-safe; set via SetEvents.
	events *events.Bus
}

// AppendNotifier is implemented by the broker. The FSM calls
// NotifyAppend on every successful applyAppend so long-poll Fetch
// waiters on followers (and leaders, redundantly) wake up on record
// arrival.
type AppendNotifier interface {
	NotifyAppend(p proto.PartitionRef)
}

// NewFSM returns an FSM bound to the given store and registry.
func NewFSM(store storage.Store, registry *topic.Registry) *FSM {
	return &FSM{store: store, registry: registry}
}

// SetAppendNotifier wires up the broker handle after FSM
// construction. Called from embed.go once broker.New has returned.
// Calling with nil clears the notifier.
func (f *FSM) SetAppendNotifier(n AppendNotifier) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notifier = n
}

func (f *FSM) loadNotifier() AppendNotifier {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.notifier
}

// SetMetrics wires a metrics registry so apply failures are visible
// via holocron_fsm_apply_errors_total. Nil clears. Called from
// embed.go after construction; follower-side apply errors would
// otherwise be invisible to operators.
func (f *FSM) SetMetrics(m *metrics.Registry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.metrics = m
}

// SetEvents wires a lifecycle-event bus so every node (including
// followers) emits topic.created / topic.updated / topic.deleted
// after the FSM applies the matching command. Nil clears.
func (f *FSM) SetEvents(e *events.Bus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = e
}

func (f *FSM) loadEvents() *events.Bus {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.events
}

func (f *FSM) recordApplyError(reason metrics.ErrorReason) {
	f.mu.RLock()
	m := f.metrics
	f.mu.RUnlock()
	if m != nil {
		m.IncFSMApplyError(reason)
	}
}

// Apply implements raft.FSM. It is invoked on every node once a Raft log
// entry is committed by the cluster (majority quorum).
func (f *FSM) Apply(rl *raft.Log) any {
	kind, body, err := Decode(rl.Data)
	if err != nil {
		f.recordApplyError(metrics.ErrReasonValidation)
		return err
	}
	switch kind {
	case CmdAppend:
		return f.applyAppend(body)
	case CmdAppendBatch:
		return f.applyAppendBatch(body)
	case CmdCreateTopic:
		return f.applyCreateTopic(body)
	case CmdDeleteTopic:
		return f.applyDeleteTopic(body)
	case CmdUpdateTopicConfig:
		return f.applyUpdateTopicConfig(body)
	default:
		f.recordApplyError(metrics.ErrReasonInternal)
		return fmt.Errorf("cluster: unknown command kind 0x%02x", byte(kind))
	}
}

func (f *FSM) applyUpdateTopicConfig(body []byte) any {
	cmd, err := DecodeUpdateTopicConfig(body)
	if err != nil {
		f.recordApplyError(metrics.ErrReasonValidation)
		return err
	}
	if err := f.registry.UpdateConfig(cmd.Name, cmd.RetentionMs, cmd.SegmentBytes); err != nil {
		f.recordApplyError(metrics.ErrReasonInternal)
		return err
	}
	f.loadEvents().Publish(events.Event{
		Kind:         events.KindTopicUpdated,
		Topic:        cmd.Name,
		RetentionMs:  cmd.RetentionMs,
		SegmentBytes: cmd.SegmentBytes,
		Account:      f.topicAccount(cmd.Name),
	})
	return nil
}

func (f *FSM) applyDeleteTopic(body []byte) any {
	cmd, err := DecodeDeleteTopic(body)
	if err != nil {
		f.recordApplyError(metrics.ErrReasonValidation)
		return err
	}
	// Read the account before deleting: afterwards the registry entry
	// is gone and the owner cannot be recovered, so an account-scoped
	// subscriber would never see the deletion.
	account := f.topicAccount(cmd.Name)
	// Idempotent: if the topic is already gone (e.g. snapshot
	// restored a state that already lacks it), the registry returns
	// ErrTopicNotFound and we treat it as success.
	_ = f.registry.Delete(cmd.Name)
	if err := f.store.DeleteTopic(context.Background(), cmd.Name); err != nil {
		f.recordApplyError(metrics.ErrReasonStorage)
		return err
	}
	f.loadEvents().Publish(events.Event{Kind: events.KindTopicDeleted, Topic: cmd.Name, Account: account})
	return nil
}

func (f *FSM) applyAppend(body []byte) any {
	cmd, err := DecodeAppend(body)
	if err != nil {
		f.recordApplyError(metrics.ErrReasonValidation)
		return err
	}
	pref := proto.PartitionRef{Topic: cmd.Topic, Index: cmd.Partition}
	// Stage 9 dedup guard: a stamped Offset at or below the local
	// store's high-water means this record is already on disk —
	// either from a prior segment-sync or from a Raft replay
	// after restart. Skip the append but report success so the
	// Raft log advances. OffsetUnstamped (the milestone-1 default)
	// disables the guard so legacy commands behave as before.
	if cmd.Offset != OffsetUnstamped {
		hw, hwErr := f.store.HighWater(context.Background(), pref)
		if hwErr == nil && cmd.Offset < hw {
			return cmd.Offset
		}
	}
	off, err := f.store.Append(context.Background(), pref, cmd.Record)
	if err != nil {
		f.recordApplyError(metrics.ErrReasonStorage)
		return err
	}
	// Wake long-poll Fetch waiters on this node. The caller (Raft)
	// has already sequenced this apply after any prior one on the
	// same partition, so firing here is race-free even on followers
	// running Apply concurrently with their own Fetch handlers.
	if n := f.loadNotifier(); n != nil {
		n.NotifyAppend(pref)
	}
	return off
}

// applyAppendBatch appends every record in the batch to the target
// partition, returning the first record's assigned offset so the
// leader can respond with BaseOffset. The whole batch is applied
// under the store's per-partition lock (each store.Append call
// acquires it), so this is correct against concurrent appends on
// other partitions but serial against appends on the same partition
// — same semantics as calling applyAppend N times in a row, just
// with one Raft log entry instead of N.
//
// Dedup guard: a stamped BaseOffset at or below the local store's
// high-water means this batch's first record is already on disk
// (replay after restart or Stage-9 segment-sync caught up past it).
// Skip the whole batch; the Raft log advances via the returned
// non-error. Intermediate overlap (BaseOffset below hw but
// BaseOffset+len(Records) above it) is deliberately not supported:
// either the batch is fully redundant or it's fully new. Stage 9
// milestone 3 can add per-record partial-overlap handling if it
// becomes a real case; today's segment-sync is whole-segment so
// the fast path covers it.
func (f *FSM) applyAppendBatch(body []byte) any {
	cmd, err := DecodeAppendBatch(body)
	if err != nil {
		f.recordApplyError(metrics.ErrReasonValidation)
		return err
	}
	pref := proto.PartitionRef{Topic: cmd.Topic, Index: cmd.Partition}
	if cmd.BaseOffset != OffsetUnstamped {
		hw, hwErr := f.store.HighWater(context.Background(), pref)
		if hwErr == nil && cmd.BaseOffset < hw {
			return cmd.BaseOffset
		}
	}
	if len(cmd.Records) == 0 {
		return int64(OffsetUnstamped)
	}
	var baseOffset int64
	for i, rec := range cmd.Records {
		off, err := f.store.Append(context.Background(), pref, rec)
		if err != nil {
			f.recordApplyError(metrics.ErrReasonStorage)
			return err
		}
		if i == 0 {
			baseOffset = off
		}
	}
	if n := f.loadNotifier(); n != nil {
		n.NotifyAppend(pref)
	}
	return baseOffset
}

func (f *FSM) applyCreateTopic(body []byte) any {
	cmd, err := DecodeCreateTopic(body)
	if err != nil {
		f.recordApplyError(metrics.ErrReasonValidation)
		return err
	}
	err = f.registry.Create(topic.Spec{
		Name:           cmd.Name,
		PartitionCount: cmd.PartitionCount,
		RetentionMs:    cmd.RetentionMs,
		SegmentBytes:   cmd.SegmentBytes,
		Account:        cmd.Account,
	})
	// Idempotent for replays: a duplicate-topic error is fine after a
	// snapshot restore or replay because the topic already exists.
	if err != nil {
		if _, lookupErr := f.registry.Get(cmd.Name); lookupErr == nil {
			return nil
		}
		f.recordApplyError(metrics.ErrReasonInternal)
		return err
	}
	f.loadEvents().Publish(events.Event{
		Kind:           events.KindTopicCreated,
		Topic:          cmd.Name,
		PartitionCount: cmd.PartitionCount,
		RetentionMs:    cmd.RetentionMs,
		SegmentBytes:   cmd.SegmentBytes,
		Account:        cmd.Account,
	})
	return nil
}

// Snapshot implements raft.FSM. Captures the topic registry's current
// state so a follower restoring from this snapshot can serve metadata
// reads immediately. Records are *not* in the snapshot: the underlying
// file-backed Store is independently durable, and bootstrapping a
// brand-new follower from a leader's records is a separate
// data-dir-copy step (tracked in TODO.md as a follow-on).
//
// The lock is released before Persist runs — the captured slice is a
// detached copy, so concurrent Apply on the FSM can't disturb it.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return &fsmSnapshot{topics: f.registry.List()}, nil
}

// Restore implements raft.FSM. Replaces the registry's topic list with
// what the snapshot stream contains. The local Store is untouched —
// the records it already holds are the authoritative source for any
// (topic, partition) the snapshot mentions.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	body, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("cluster: snapshot read: %w", err)
	}
	if len(body) == 0 {
		// Legacy (batch <17) snapshots carry no payload — leave the
		// registry as-is; it was either hydrated from disk metadata
		// or will be filled by future log entries.
		return nil
	}
	var topics []proto.TopicConfig
	if err := json.Unmarshal(body, &topics); err != nil {
		return fmt.Errorf("cluster: snapshot decode: %w", err)
	}
	f.registry.Hydrate(topics)
	return nil
}

// fsmSnapshot persists the topic-registry slice as a single JSON
// document on the snapshot sink. Idempotent — restoring the same
// snapshot twice is a no-op.
type fsmSnapshot struct {
	topics []proto.TopicConfig
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	body, err := json.Marshal(s.topics)
	if err != nil {
		_ = sink.Cancel()
		return err
	}
	if _, err := sink.Write(body); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}

// topicAccount returns the account owning name, or "" when the topic
// is unknown. Lifecycle events carry it so account-scoped subscribers
// can filter them.
func (f *FSM) topicAccount(name string) string {
	cfg, err := f.registry.Get(name)
	if err != nil {
		return ""
	}
	return cfg.Account
}
