package dispatch_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Pratanu123/notification-engine/internal/config"
	"github.com/Pratanu123/notification-engine/internal/dispatch"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/vendors"
	"github.com/Pratanu123/notification-engine/internal/vendors/registry"
)

func TestMultiChannelIndependentAndPartial(t *testing.T) {
	cfg := config.Config{
		SMSVendorA:      config.VendorConfig{FailureRate: 0, LatencyMinMs: 20, LatencyMaxMs: 40},
		SMSVendorB:      config.VendorConfig{FailureRate: 0, LatencyMinMs: 20, LatencyMaxMs: 40},
		WhatsAppVendorA: config.VendorConfig{FailureRate: 1, LatencyMinMs: 30, LatencyMaxMs: 60},
		WhatsAppVendorB: config.VendorConfig{FailureRate: 1, LatencyMinMs: 30, LatencyMaxMs: 60},
		EmailVendorA:    config.VendorConfig{FailureRate: 0, LatencyMinMs: 20, LatencyMaxMs: 40},
		EmailVendorB:    config.VendorConfig{FailureRate: 0, LatencyMinMs: 20, LatencyMaxMs: 40},
	}

	engine := dispatch.NewEngine(registry.New(cfg), nil)
	start := time.Now()
	results, overall := engine.Dispatch(
		context.Background(),
		[]string{model.ChannelSMS, model.ChannelWhatsApp, model.ChannelEmail},
		model.ModeSequential,
		"+15551234567",
		"hello",
	)
	elapsed := time.Since(start)

	if overall != model.StatusPartiallyDelivered {
		t.Fatalf("expected partially_delivered, got %s (results=%+v)", overall, results)
	}
	if results[model.ChannelSMS].Status != model.StatusDelivered {
		t.Fatalf("sms should deliver: %+v", results[model.ChannelSMS])
	}
	if results[model.ChannelEmail].Status != model.StatusDelivered {
		t.Fatalf("email should deliver: %+v", results[model.ChannelEmail])
	}
	if results[model.ChannelWhatsApp].Status != model.StatusFailed {
		t.Fatalf("whatsapp should fail: %+v", results[model.ChannelWhatsApp])
	}

	// Channels run concurrently: wall time should be closer to slowest channel
	// than to the sum of all channels.
	if elapsed > 350*time.Millisecond {
		t.Fatalf("expected concurrent dispatch, took %v", elapsed)
	}
}

func TestChannelFailureDoesNotCancelSiblings(t *testing.T) {
	cfg := config.Config{
		SMSVendorA:      config.VendorConfig{FailureRate: 1, LatencyMinMs: 10, LatencyMaxMs: 20},
		SMSVendorB:      config.VendorConfig{FailureRate: 1, LatencyMinMs: 10, LatencyMaxMs: 20},
		WhatsAppVendorA: config.VendorConfig{FailureRate: 0, LatencyMinMs: 80, LatencyMaxMs: 100},
		WhatsAppVendorB: config.VendorConfig{FailureRate: 0, LatencyMinMs: 80, LatencyMaxMs: 100},
		EmailVendorA:    config.VendorConfig{FailureRate: 0, LatencyMinMs: 80, LatencyMaxMs: 100},
		EmailVendorB:    config.VendorConfig{FailureRate: 0, LatencyMinMs: 80, LatencyMaxMs: 100},
	}

	engine := dispatch.NewEngine(registry.New(cfg), nil)
	results, overall := engine.Dispatch(
		context.Background(),
		[]string{model.ChannelSMS, model.ChannelWhatsApp, model.ChannelEmail},
		model.ModeSequential,
		"user@example.com",
		"hi",
	)

	if overall != model.StatusPartiallyDelivered {
		t.Fatalf("got %s", overall)
	}
	if results[model.ChannelWhatsApp].Status != model.StatusDelivered {
		t.Fatalf("whatsapp cancelled unexpectedly: %+v", results[model.ChannelWhatsApp])
	}
	if results[model.ChannelEmail].Status != model.StatusDelivered {
		t.Fatalf("email cancelled unexpectedly: %+v", results[model.ChannelEmail])
	}
}

func TestFanoutFirstSuccess(t *testing.T) {
	cfg := config.Config{
		SMSVendorA: config.VendorConfig{FailureRate: 0, LatencyMinMs: 30, LatencyMaxMs: 40},
		SMSVendorB: config.VendorConfig{FailureRate: 0, LatencyMinMs: 200, LatencyMaxMs: 250},
	}
	// Only SMS registered with meaningful config for this test; other channels unused.
	cfg.WhatsAppVendorA = cfg.SMSVendorA
	cfg.WhatsAppVendorB = cfg.SMSVendorB
	cfg.EmailVendorA = cfg.SMSVendorA
	cfg.EmailVendorB = cfg.SMSVendorB

	engine := dispatch.NewEngine(registry.New(cfg), nil)
	results, overall := engine.Dispatch(
		context.Background(),
		[]string{model.ChannelSMS},
		model.ModeFanout,
		"+1",
		"fanout",
	)
	if overall != model.StatusDelivered {
		t.Fatalf("expected delivered, got %s", overall)
	}
	if results[model.ChannelSMS].Vendor == "" {
		t.Fatal("expected a winning vendor")
	}
}

func TestAggregateStatus(t *testing.T) {
	cases := []struct {
		name string
		in   map[string]model.ChannelResult
		want string
	}{
		{"all ok", map[string]model.ChannelResult{"sms": {Status: model.StatusDelivered}}, model.StatusDelivered},
		{"all fail", map[string]model.ChannelResult{"sms": {Status: model.StatusFailed}}, model.StatusFailed},
		{"partial", map[string]model.ChannelResult{
			"sms":   {Status: model.StatusDelivered},
			"email": {Status: model.StatusFailed},
		}, model.StatusPartiallyDelivered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := dispatch.AggregateStatus(tc.in); got != tc.want {
				t.Fatalf("got %s want %s", got, tc.want)
			}
		})
	}
}

// Ensure concurrent channel dispatch actually overlaps in time.
func TestConcurrentChannelsOverlap(t *testing.T) {
	var concurrent int32
	var maxConcurrent int32

	slow := &countingVendor{name: "slow", delay: 80 * time.Millisecond, concurrent: &concurrent, max: &maxConcurrent}
	fastFail := &countingVendor{name: "fail", delay: 80 * time.Millisecond, fail: true, concurrent: &concurrent, max: &maxConcurrent}

	reg := registry.NewTest(map[string][]vendors.Vendor{
		"sms":      {fastFail},
		"whatsapp": {slow},
	})
	engine := dispatch.NewEngine(reg, nil)
	_, _ = engine.Dispatch(context.Background(), []string{"sms", "whatsapp"}, model.ModeSequential, "x", "y")

	if atomic.LoadInt32(&maxConcurrent) < 2 {
		t.Fatalf("expected overlapping channel work, maxConcurrent=%d", maxConcurrent)
	}
}

type countingVendor struct {
	name       string
	delay      time.Duration
	fail       bool
	concurrent *int32
	max        *int32
}

func (c *countingVendor) Name() string { return c.name }

func (c *countingVendor) Send(ctx context.Context, msg vendors.Message) error {
	n := atomic.AddInt32(c.concurrent, 1)
	for {
		cur := atomic.LoadInt32(c.max)
		if n <= cur || atomic.CompareAndSwapInt32(c.max, cur, n) {
			break
		}
	}
	defer atomic.AddInt32(c.concurrent, -1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(c.delay):
	}
	if c.fail {
		return context.DeadlineExceeded
	}
	return nil
}
