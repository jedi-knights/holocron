package embed

import (
	"context"
	"time"

	"github.com/jedi-knights/holocron/broker/internal/events"
)

// startActivityEmitter launches a background goroutine that ticks
// at b.activityInterval, drains the activity tracker, and emits
// one topic.activity event per topic with non-zero counts in the
// window.
//
// A zero interval disables the emitter — useful in tests that
// drive the drain synchronously via FlushActivity. The emitter
// stops cleanly on Close via stopActivityEmit + activityEmitDoneCh.
func (b *Broker) startActivityEmitter() {
	if b.activityTracker == nil || b.eventBus == nil || b.activityInterval <= 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	b.mu.Lock()
	b.stopActivityEmit = cancel
	b.activityEmitDoneCh = done
	b.mu.Unlock()

	go func() {
		defer close(done)
		ticker := time.NewTicker(b.activityInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				b.emitActivity()
			}
		}
	}()
}

// emitActivity drains the tracker once and publishes one event per
// topic with activity in the window. Exported-but-unexported — the
// test helper FlushActivity drives this synchronously.
func (b *Broker) emitActivity() {
	windowMs := b.activityInterval.Milliseconds()
	now := time.Now().UTC()
	b.emitClientActivity(now, windowMs)

	samples := b.activityTracker.SnapshotAndReset()
	if len(samples) == 0 {
		return
	}
	for _, s := range samples {
		// Stamp the owning account so account-scoped subscribers can
		// filter. One registry read per active topic per tick — the
		// tracker only reports topics that saw traffic, so a quiet
		// broker does no lookups at all.
		account := ""
		if cfg, err := b.registry.Get(s.Topic); err == nil {
			account = cfg.Account
		}
		b.eventBus.Publish(events.Event{
			Kind:            events.KindTopicActivity,
			Topic:           s.Topic,
			Timestamp:       now,
			WindowMs:        windowMs,
			RecordsProduced: s.RecordsProduced,
			RecordsConsumed: s.RecordsConsumed,
			BytesProduced:   s.BytesProduced,
			BytesConsumed:   s.BytesConsumed,
			Account:         account,
		})
	}
}

// emitClientActivity publishes one client.activity rollup when wire
// connections opened or closed during the window. A quiet broker emits
// nothing, matching topic.activity — otherwise every idle deployment
// ships an event every second forever.
//
// The event carries no Account deliberately: the counts aggregate every
// tenant on the broker, so there is no account they belong to, and the
// empty value is what keeps them out of an account-scoped subscriber's
// stream. Connection totals are operator information.
func (b *Broker) emitClientActivity(now time.Time, windowMs int64) {
	if b.metrics == nil || b.eventBus == nil {
		return
	}
	accepted, closed := b.metrics.ConnectionTotals()
	connected, disconnected, open := b.clientChurn.drain(accepted, closed)
	if connected == 0 && disconnected == 0 {
		return
	}
	b.eventBus.Publish(events.Event{
		Kind:      events.KindClientActivity,
		Timestamp: now,
		WindowMs:  windowMs,
		Clients: &events.ClientActivity{
			Connected:    connected,
			Disconnected: disconnected,
			Open:         open,
		},
	})
}

// FlushActivity drains the activity tracker and emits events
// immediately, bypassing the ticker. Intended for tests that need
// deterministic timing; callers of the public API should rely on
// the background ticker instead.
func (b *Broker) FlushActivity() { b.emitActivity() }

// stopActivityEmitter signals the activity goroutine to exit and
// waits for it. Safe to call multiple times; a no-op after the
// first.
func (b *Broker) stopActivityEmitter() {
	b.mu.Lock()
	stop := b.stopActivityEmit
	done := b.activityEmitDoneCh
	b.stopActivityEmit = nil
	b.activityEmitDoneCh = nil
	b.mu.Unlock()
	if stop != nil {
		stop()
	}
	if done != nil {
		<-done
	}
}
