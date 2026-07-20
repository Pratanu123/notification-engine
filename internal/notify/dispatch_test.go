package notify_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/notify"
	"github.com/Pratanu123/notification-engine/internal/vendors"
)

type mockVendor struct {
	name      string
	delay     time.Duration
	err       error
	calls     *atomic.Int32
	cancelled *atomic.Int32
	started   chan struct{}
	blockUntil <-chan struct{}
}

func (m *mockVendor) Name() string { return m.name }

func (m *mockVendor) Send(ctx context.Context, msg vendors.Message) error {
	if m.calls != nil {
		m.calls.Add(1)
	}
	if m.started != nil {
		select {
		case <-m.started:
		default:
			close(m.started)
		}
	}
	if m.blockUntil != nil {
		select {
		case <-ctx.Done():
			if m.cancelled != nil {
				m.cancelled.Add(1)
			}
			return ctx.Err()
		case <-m.blockUntil:
		}
	}
	if m.delay > 0 {
		timer := time.NewTimer(m.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			if m.cancelled != nil {
				m.cancelled.Add(1)
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
	return m.err
}

func TestFanoutFirstSuccessCancelsOthers(t *testing.T) {
	var fastCalls, slowCalls, slowCancelled atomic.Int32
	release := make(chan struct{})
	slowStarted := make(chan struct{})

	fast := &mockVendor{name: "fast", delay: 20 * time.Millisecond, calls: &fastCalls}
	slow := &mockVendor{
		name:       "slow",
		calls:      &slowCalls,
		cancelled:  &slowCancelled,
		started:    slowStarted,
		blockUntil: release,
	}

	engine := notify.NewEngine(notify.MapLookup{
		"sms": {fast, slow},
	}, nil)

	result := engine.DispatchChannel(context.Background(), "sms", model.ModeFanout, "+1", "hi")
	require.Equal(t, model.StatusDelivered, result.Status)
	assert.Equal(t, "fast", result.Vendor)

	// Wait for slow goroutine to observe cancellation.
	select {
	case <-slowStarted:
	case <-time.After(time.Second):
		t.Fatal("slow vendor never started")
	}
	// Give cancel a moment to propagate, then unblock if still waiting.
	deadline := time.After(500 * time.Millisecond)
	for slowCancelled.Load() == 0 {
		select {
		case <-deadline:
			close(release)
			t.Fatal("slow vendor was not cancelled via context")
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	close(release)

	assert.GreaterOrEqual(t, fastCalls.Load(), int32(1))
	assert.GreaterOrEqual(t, slowCancelled.Load(), int32(1), "losing vendor must see ctx cancellation")
}

func TestSequentialStopsAtFirstSuccess(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := &mockVendor{name: "A", calls: &aCalls}
	b := &mockVendor{name: "B", calls: &bCalls}

	engine := notify.NewEngine(notify.MapLookup{"sms": {a, b}}, nil)
	result := engine.DispatchChannel(context.Background(), "sms", model.ModeSequential, "+1", "hi")

	require.Equal(t, model.StatusDelivered, result.Status)
	assert.Equal(t, "A", result.Vendor)
	assert.Equal(t, int32(1), aCalls.Load())
	assert.Equal(t, int32(0), bCalls.Load(), "remaining vendors must not be called")
}

func TestSequentialFallbackOnFailure(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := &mockVendor{name: "A", err: errors.New("down"), calls: &aCalls}
	b := &mockVendor{name: "B", calls: &bCalls}

	engine := notify.NewEngine(notify.MapLookup{"sms": {a, b}}, nil)
	result := engine.DispatchChannel(context.Background(), "sms", model.ModeSequential, "+1", "hi")

	require.Equal(t, model.StatusDelivered, result.Status)
	assert.Equal(t, "B", result.Vendor)
	assert.Equal(t, int32(1), aCalls.Load())
	assert.Equal(t, int32(1), bCalls.Load())
}

func TestMultiChannelFailureDoesNotCancelSiblings(t *testing.T) {
	var smsCalls, emailCalls, emailCancelled atomic.Int32
	smsGate := make(chan struct{})

	sms := &mockVendor{
		name:       "sms-fail",
		err:        errors.New("sms down"),
		calls:      &smsCalls,
		blockUntil: smsGate,
	}
	email := &mockVendor{
		name:      "email-ok",
		delay:     80 * time.Millisecond,
		calls:     &emailCalls,
		cancelled: &emailCancelled,
	}

	engine := notify.NewEngine(notify.MapLookup{
		"sms":   {sms},
		"email": {email},
	}, nil)

	done := make(chan struct{})
	var results map[string]model.ChannelResult
	var overall string
	go func() {
		defer close(done)
		results, overall = engine.Dispatch(context.Background(), []string{"sms", "email"}, model.ModeSequential, "x", "y")
	}()

	// Let both start; fail SMS while email is still in flight.
	time.Sleep(20 * time.Millisecond)
	close(smsGate)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatch hung")
	}

	assert.Equal(t, model.StatusPartiallyDelivered, overall)
	assert.Equal(t, model.StatusFailed, results["sms"].Status)
	assert.Equal(t, model.StatusDelivered, results["email"].Status)
	assert.Equal(t, int32(0), emailCancelled.Load(), "email must not be cancelled when sms fails")
	assert.GreaterOrEqual(t, emailCalls.Load(), int32(1))
}

func TestMultiChannelConcurrentOverlap(t *testing.T) {
	var concurrent, maxConcurrent atomic.Int32
	mk := func(name string, fail bool) *countingVendor {
		return &countingVendor{name: name, fail: fail, delay: 60 * time.Millisecond, concurrent: &concurrent, max: &maxConcurrent}
	}
	engine := notify.NewEngine(notify.MapLookup{
		"sms":   {mk("sms", true)},
		"email": {mk("email", false)},
	}, nil)

	_, _ = engine.Dispatch(context.Background(), []string{"sms", "email"}, model.ModeSequential, "x", "y")
	assert.GreaterOrEqual(t, maxConcurrent.Load(), int32(2), "channels must overlap in time")
}

type countingVendor struct {
	name       string
	delay      time.Duration
	fail       bool
	concurrent *atomic.Int32
	max        *atomic.Int32
}

func (c *countingVendor) Name() string { return c.name }

func (c *countingVendor) Send(ctx context.Context, msg vendors.Message) error {
	n := c.concurrent.Add(1)
	for {
		cur := c.max.Load()
		if n <= cur || c.max.CompareAndSwap(cur, n) {
			break
		}
	}
	defer c.concurrent.Add(-1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(c.delay):
	}
	if c.fail {
		return errors.New("fail")
	}
	return nil
}

// IdempotencyCache stores prior dispatch results by key (unit-level helper for the guarantee).
type IdempotencyCache struct {
	mu    sync.Mutex
	items map[string]cached
}

type cached struct {
	id      string
	results map[string]model.ChannelResult
	overall string
}

func NewIdempotencyCache() *IdempotencyCache {
	return &IdempotencyCache{items: make(map[string]cached)}
}

func (c *IdempotencyCache) DispatchOnce(key string, dispatch func() (string, map[string]model.ChannelResult, string)) (string, map[string]model.ChannelResult, string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.items[key]; ok {
		return prev.id, prev.results, prev.overall, true
	}
	id, results, overall := dispatch()
	c.items[key] = cached{id: id, results: results, overall: overall}
	return id, results, overall, false
}

func TestIdempotencySameKeyDoesNotDispatchTwice(t *testing.T) {
	var calls atomic.Int32
	v := &mockVendor{name: "v", calls: &calls}
	engine := notify.NewEngine(notify.MapLookup{"sms": {v}}, nil)
	cache := NewIdempotencyCache()

	dispatch := func() (string, map[string]model.ChannelResult, string) {
		results, overall := engine.Dispatch(context.Background(), []string{"sms"}, model.ModeSequential, "+1", "hi")
		return "id-1", results, overall
	}

	id1, r1, o1, hit1 := cache.DispatchOnce("key-abc", dispatch)
	id2, r2, o2, hit2 := cache.DispatchOnce("key-abc", dispatch)

	assert.False(t, hit1)
	assert.True(t, hit2, "second submit with same key must be a cache hit")
	assert.Equal(t, id1, id2)
	assert.Equal(t, o1, o2)
	assert.Equal(t, r1["sms"].Status, r2["sms"].Status)
	assert.Equal(t, int32(1), calls.Load(), "vendor must only be invoked once")
}
