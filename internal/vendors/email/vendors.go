package email

import (
	"github.com/Pratanu123/notification-engine/internal/config"
	"github.com/Pratanu123/notification-engine/internal/vendors"
)

// MockEmailVendorA is a faster email vendor with occasional failures.
type MockEmailVendorA struct {
	vendors.BaseMock
}

func NewMockEmailVendorA(cfg config.VendorConfig) *MockEmailVendorA {
	return &MockEmailVendorA{BaseMock: vendors.BaseMock{
		VendorName: "MockEmailVendorA",
		Cfg: vendors.MockConfig{
			FailureRate:  cfg.FailureRate,
			LatencyMinMs: cfg.LatencyMinMs,
			LatencyMaxMs: cfg.LatencyMaxMs,
		},
	}}
}

// MockEmailVendorB is a slower, more reliable email vendor.
type MockEmailVendorB struct {
	vendors.BaseMock
}

func NewMockEmailVendorB(cfg config.VendorConfig) *MockEmailVendorB {
	return &MockEmailVendorB{BaseMock: vendors.BaseMock{
		VendorName: "MockEmailVendorB",
		Cfg: vendors.MockConfig{
			FailureRate:  cfg.FailureRate,
			LatencyMinMs: cfg.LatencyMinMs,
			LatencyMaxMs: cfg.LatencyMaxMs,
		},
	}}
}
