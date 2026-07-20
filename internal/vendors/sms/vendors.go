package sms

import (
	"github.com/Pratanu123/notification-engine/internal/config"
	"github.com/Pratanu123/notification-engine/internal/vendors"
)

// MockSmsVendorA is a fast SMS vendor with occasional failures.
type MockSmsVendorA struct {
	vendors.BaseMock
}

func NewMockSmsVendorA(cfg config.VendorConfig) *MockSmsVendorA {
	return &MockSmsVendorA{BaseMock: vendors.BaseMock{
		VendorName: "MockSmsVendorA",
		Cfg: vendors.MockConfig{
			FailureRate:  cfg.FailureRate,
			LatencyMinMs: cfg.LatencyMinMs,
			LatencyMaxMs: cfg.LatencyMaxMs,
		},
	}}
}

// MockSmsVendorB is a slower but more reliable SMS vendor.
type MockSmsVendorB struct {
	vendors.BaseMock
}

func NewMockSmsVendorB(cfg config.VendorConfig) *MockSmsVendorB {
	return &MockSmsVendorB{BaseMock: vendors.BaseMock{
		VendorName: "MockSmsVendorB",
		Cfg: vendors.MockConfig{
			FailureRate:  cfg.FailureRate,
			LatencyMinMs: cfg.LatencyMinMs,
			LatencyMaxMs: cfg.LatencyMaxMs,
		},
	}}
}
