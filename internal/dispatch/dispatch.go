package dispatch

import (
	"context"
	"sync"
	"time"

	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/vendors"
	"github.com/Pratanu123/notification-engine/internal/vendors/registry"
)

// Engine orchestrates multi-channel delivery. Each channel runs independently
// with its own fan-out or sequential vendor logic; channel failures do not
// cancel or block other channels.
type Engine struct {
	reg *registry.Registry
}

func NewEngine(reg *registry.Registry) *Engine {
	return &Engine{reg: reg}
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
			// Per-channel context is derived from the parent but is never
			// cancelled by sibling channel outcomes.
			result := e.dispatchChannel(ctx, ch, mode, to, message)
			mu.Lock()
			results[ch] = result
			mu.Unlock()
		}()
	}

	wg.Wait()
	return results, AggregateStatus(results)
}

func (e *Engine) dispatchChannel(ctx context.Context, channel, mode, to, message string) model.ChannelResult {
	channelVendors, err := e.reg.VendorsFor(channel)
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

// sequential tries vendors one-by-one until one succeeds (failover).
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

		attempt := trySend(ctx, v, msg)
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

// fanout races all vendors in parallel; the first success wins. Remaining
// in-flight sends are cancelled for this channel only.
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
			attempt := trySend(ctx, v, msg)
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
			cancel() // stop remaining vendors for this channel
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

func trySend(ctx context.Context, v vendors.Vendor, msg vendors.Message) model.Attempt {
	start := time.Now()
	err := v.Send(ctx, msg)
	latency := time.Since(start).Milliseconds()
	at := time.Now().UTC()

	if err != nil {
		return model.Attempt{
			Vendor:    v.Name(),
			Success:   false,
			Error:     err.Error(),
			LatencyMs: latency,
			At:        at,
		}
	}
	return model.Attempt{
		Vendor:    v.Name(),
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
	for _, r := range results {
		switch r.Status {
		case model.StatusDelivered:
			delivered++
		default:
			failed++
		}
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
