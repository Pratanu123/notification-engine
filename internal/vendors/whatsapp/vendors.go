package whatsapp

import (
	"github.com/Pratanu123/notification-engine/internal/config"
	"github.com/Pratanu123/notification-engine/internal/vendors"
)

// MockWaVendorA is a faster WhatsApp vendor with higher failure chance.
type MockWaVendorA struct {
	vendors.BaseMock
}

func NewMockWaVendorA(cfg config.VendorConfig) *MockWaVendorA {
	return &MockWaVendorA{BaseMock: vendors.BaseMock{
		VendorName: "MockWaVendorA",
		Cfg: vendors.MockConfig{
			FailureRate:  cfg.FailureRate,
			LatencyMinMs: cfg.LatencyMinMs,
			LatencyMaxMs: cfg.LatencyMaxMs,
		},
	}}
}

// MockWaVendorB is a slower, more reliable WhatsApp vendor.
type MockWaVendorB struct {
	vendors.BaseMock
}

func NewMockWaVendorB(cfg config.VendorConfig) *MockWaVendorB {
	return &MockWaVendorB{BaseMock: vendors.BaseMock{
		VendorName: "MockWaVendorB",
		Cfg: vendors.MockConfig{
			FailureRate:  cfg.FailureRate,
			LatencyMinMs: cfg.LatencyMinMs,
			LatencyMaxMs: cfg.LatencyMaxMs,
		},
	}}
}
