package vendors

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

// Message is the payload passed to a vendor Send call.
type Message struct {
	To      string
	Body    string
	Channel string
}

// Vendor is the common interface for all channel vendors.
type Vendor interface {
	Name() string
	Send(ctx context.Context, msg Message) error
}

// MockConfig controls simulated latency and failure for mock vendors.
type MockConfig struct {
	FailureRate  float64
	LatencyMinMs int
	LatencyMaxMs int
}

// BaseMock implements shared mock send behavior used by all channel mocks.
type BaseMock struct {
	VendorName string
	Cfg        MockConfig
}

func (m *BaseMock) Name() string { return m.VendorName }

func (m *BaseMock) Send(ctx context.Context, msg Message) error {
	minMs := m.Cfg.LatencyMinMs
	maxMs := m.Cfg.LatencyMaxMs
	if maxMs < minMs {
		maxMs = minMs
	}
	latency := minMs
	if maxMs > minMs {
		latency = minMs + rand.Intn(maxMs-minMs+1)
	}

	timer := time.NewTimer(time.Duration(latency) * time.Millisecond)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}

	if rand.Float64() < m.Cfg.FailureRate {
		return fmt.Errorf("%s: simulated delivery failure", m.VendorName)
	}
	return nil
}
