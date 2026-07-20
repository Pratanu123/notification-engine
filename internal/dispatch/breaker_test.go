package dispatch_test

import (
	"context"
	"testing"
	"time"

	"github.com/Pratanu123/notification-engine/internal/breaker"
	"github.com/Pratanu123/notification-engine/internal/config"
	"github.com/Pratanu123/notification-engine/internal/dispatch"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/vendors/registry"
)

func TestBreakerSkipsOpenVendor(t *testing.T) {
	cfg := config.Config{
		SMSVendorA:      config.VendorConfig{FailureRate: 1, LatencyMinMs: 80, LatencyMaxMs: 100},
		SMSVendorB:      config.VendorConfig{FailureRate: 0, LatencyMinMs: 20, LatencyMaxMs: 30},
		WhatsAppVendorA: config.VendorConfig{FailureRate: 0, LatencyMinMs: 1, LatencyMaxMs: 2},
		WhatsAppVendorB: config.VendorConfig{FailureRate: 0, LatencyMinMs: 1, LatencyMaxMs: 2},
		EmailVendorA:    config.VendorConfig{FailureRate: 0, LatencyMinMs: 1, LatencyMaxMs: 2},
		EmailVendorB:    config.VendorConfig{FailureRate: 0, LatencyMinMs: 1, LatencyMaxMs: 2},
	}

	breakers := breaker.NewRegistry(breaker.Config{FailureThreshold: 2, Cooldown: time.Minute}, nil)
	engine := dispatch.NewEngine(registry.New(cfg), breakers)

	// Trip MockSmsVendorA.
	for i := 0; i < 2; i++ {
		_ = engine.DispatchChannel(context.Background(), model.ChannelSMS, model.ModeSequential, "+1", "trip")
	}
	if breakers.Get("MockSmsVendorA").State() != breaker.Open {
		t.Fatalf("expected MockSmsVendorA open, got %s", breakers.Get("MockSmsVendorA").State())
	}

	start := time.Now()
	result := engine.DispatchChannel(context.Background(), model.ChannelSMS, model.ModeSequential, "+1", "skip")
	elapsed := time.Since(start)

	if result.Status != model.StatusDelivered {
		t.Fatalf("expected delivered via B, got %+v", result)
	}
	if result.Vendor != "MockSmsVendorB" {
		t.Fatalf("expected MockSmsVendorB, got %s", result.Vendor)
	}
	if len(result.Attempts) < 1 || !result.Attempts[0].Skipped {
		t.Fatalf("expected first attempt skipped: %+v", result.Attempts)
	}
	// Skipping A (would take ~80-100ms) should make this much faster than calling A.
	if elapsed > 70*time.Millisecond {
		t.Fatalf("expected fast skip of open breaker, took %v", elapsed)
	}
}
