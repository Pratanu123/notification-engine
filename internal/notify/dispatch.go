package notify

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Pratanu123/notification-engine/internal/breaker"
	"github.com/Pratanu123/notification-engine/internal/metrics"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/vendors"
)

// VendorLookup resolves vendors for a channel (registry or test map).
type VendorLookup interface {
	VendorsFor(channel string) ([]vendors.Vendor, error)
}

// MapLookup is a simple VendorLookup for tests.
type MapLookup map[string][]vendors.Vendor

func (m MapLookup) VendorsFor(channel string) ([]vendors.Vendor, error) {
	vs, ok := m[channel]
	if !ok || len(vs) == 0 {
		return nil, fmt.Errorf("unsupported channel %q", channel)
	}
	return vs, nil
}

// Engine orchestrates multi-channel delivery. Each channel runs independently
// with its own fan-out or sequential vendor logic; channel failures do not
// cancel or block other channels.
type Engine struct {
	lookup   VendorLookup
	breakers *breaker.Registry
}

func NewEngine(lookup VendorLookup, breakers *breaker.Registry) *Engine {
	return &Engine{lookup: lookup, breakers: breakers}
}

// Dispatch runs all requested channels concurrently and returns per-channel
// results plus an aggregate overall status.
func (e *Engine) Dispatch(ctx context.Context, channels []string, mode, to, message string) (map[string]model.ChannelResult, string) {
	results := make(map[string]model.ChannelResult, len(channels))
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, ch := range channels {
		ch := ch
		wg.Add(1)
		go func() {
			defer wg.Done()
			result := e.DispatchChannel(ctx, ch, mode, to, message)
			mu.Lock()
			results[ch] = result
			mu.Unlock()
		}()
	}

	wg.Wait()
	return results, AggregateStatus(results)
}

// DispatchChannel runs vendor logic for a single channel (used by retries).
func (e *Engine) DispatchChannel(ctx context.Context, channel, mode, to, message string) model.ChannelResult {
	start := time.Now()
	result := e.dispatchChannel(ctx, channel, mode, to, message)
	metrics.NotifyDispatchDuration.WithLabelValues(channel).Observe(time.Since(start).Seconds())
	return result
}

func (e *Engine) dispatchChannel(ctx context.Context, channel, mode, to, message string) model.ChannelResult {
	channelVendors, err := e.lookup.VendorsFor(channel)
	if err != nil {
		return model.ChannelResult{
			Status: model.StatusFailed,
			Attempts: []model.Attempt{{
				Vendor:  "none",
				Success: false,
				Error:   err.Error(),
				At:      time.Now().UTC(),
			}},
		}
	}

	msg := vendors.Message{To: to, Body: message, Channel: channel}

	switch mode {
	case model.ModeFanout:
		return e.fanout(ctx, channelVendors, msg)
	default:
		return e.sequential(ctx, channelVendors, msg)
	}
}

func (e *Engine) sequential(ctx context.Context, channelVendors []vendors.Vendor, msg vendors.Message) model.ChannelResult {
	attempts := make([]model.Attempt, 0, len(channelVendors))

	for _, v := range channelVendors {
		if ctx.Err() != nil {
			attempts = append(attempts, model.Attempt{
				Vendor:  v.Name(),
				Success: false,
				Error:   ctx.Err().Error(),
				At:      time.Now().UTC(),
			})
			break
		}

		attempt := e.trySend(ctx, v, msg)
		attempts = append(attempts, attempt)
		if attempt.Success {
			return model.ChannelResult{
				Status:   model.StatusDelivered,
				Vendor:   v.Name(),
				Attempts: attempts,
			}
		}
	}

	return model.ChannelResult{
		Status:   model.StatusFailed,
		Attempts: attempts,
	}
}

func (e *Engine) fanout(ctx context.Context, channelVendors []vendors.Vendor, msg vendors.Message) model.ChannelResult {
	type outcome struct {
		attempt model.Attempt
		name    string
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan outcome, len(channelVendors))
	var wg sync.WaitGroup

	for _, v := range channelVendors {
		v := v
		wg.Add(1)
		go func() {
			defer wg.Done()
			attempt := e.trySend(ctx, v, msg)
			ch <- outcome{attempt: attempt, name: v.Name()}
		}()
	}

	go func() {
		wg.Wait()
		close(ch)
	}()

	attempts := make([]model.Attempt, 0, len(channelVendors))
	var winner string

	for out := range ch {
		attempts = append(attempts, out.attempt)
		if out.attempt.Success && winner == "" {
			winner = out.name
			cancel()
		}
	}

	if winner != "" {
		return model.ChannelResult{
			Status:   model.StatusDelivered,
			Vendor:   winner,
			Attempts: attempts,
		}
	}

	return model.ChannelResult{
		Status:   model.StatusFailed,
		Attempts: attempts,
	}
}

func (e *Engine) trySend(ctx context.Context, v vendors.Vendor, msg vendors.Message) model.Attempt {
	name := v.Name()
	at := time.Now().UTC()

	if e.breakers != nil {
		b := e.breakers.Get(name)
		if !b.Allow() {
			return model.Attempt{
				Vendor:  name,
				Success: false,
				Skipped: true,
				Error:   fmt.Sprintf("circuit breaker open for %s", name),
				At:      at,
			}
		}
	}

	start := time.Now()
	err := v.Send(ctx, msg)
	elapsed := time.Since(start)
	latency := elapsed.Milliseconds()
	at = time.Now().UTC()
	metrics.VendorCallDuration.WithLabelValues(name).Observe(elapsed.Seconds())

	if err != nil {
		if e.breakers != nil {
			e.breakers.Get(name).RecordFailure()
		}
		metrics.VendorCalls.WithLabelValues(name, "failure").Inc()
		return model.Attempt{
			Vendor:    name,
			Success:   false,
			Error:     err.Error(),
			LatencyMs: latency,
			At:        at,
		}
	}

	if e.breakers != nil {
		e.breakers.Get(name).RecordSuccess()
	}
	metrics.VendorCalls.WithLabelValues(name, "success").Inc()
	return model.Attempt{
		Vendor:    name,
		Success:   true,
		LatencyMs: latency,
		At:        at,
	}
}

// AggregateStatus derives overall notification status from per-channel results.
func AggregateStatus(results map[string]model.ChannelResult) string {
	if len(results) == 0 {
		return model.StatusFailed
	}

	delivered := 0
	failed := 0
	retrying := 0
	for _, r := range results {
		switch r.Status {
		case model.StatusDelivered:
			delivered++
		case model.StatusRetrying:
			retrying++
		default:
			failed++
		}
	}

	if retrying > 0 {
		if delivered > 0 {
			return model.StatusPartiallyDelivered
		}
		return model.StatusProcessing
	}

	switch {
	case delivered == len(results):
		return model.StatusDelivered
	case failed == len(results):
		return model.StatusFailed
	default:
		return model.StatusPartiallyDelivered
	}
}
