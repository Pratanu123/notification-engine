package config

import (
	"os"
	"strconv"
	"strings"
)

type VendorConfig struct {
	FailureRate  float64
	LatencyMinMs int
	LatencyMaxMs int
}

type Config struct {
	HTTPAddr     string
	DatabaseURL  string
	DispatchMode string // default: sequential | fanout

	SMSVendorA      VendorConfig
	SMSVendorB      VendorConfig
	WhatsAppVendorA VendorConfig
	WhatsAppVendorB VendorConfig
	EmailVendorA    VendorConfig
	EmailVendorB    VendorConfig
}

func Load() Config {
	return Config{
		HTTPAddr:     getEnv("HTTP_ADDR", ":8080"),
		DatabaseURL:  getEnv("DATABASE_URL", "postgres://notify:notify@localhost:5432/notification_engine?sslmode=disable"),
		DispatchMode: strings.ToLower(getEnv("DISPATCH_MODE", "sequential")),

		SMSVendorA: VendorConfig{
			FailureRate:  getEnvFloat("MOCK_SMS_VENDOR_A_FAILURE_RATE", 0.15),
			LatencyMinMs: getEnvInt("MOCK_SMS_VENDOR_A_LATENCY_MIN_MS", 40),
			LatencyMaxMs: getEnvInt("MOCK_SMS_VENDOR_A_LATENCY_MAX_MS", 120),
		},
		SMSVendorB: VendorConfig{
			FailureRate:  getEnvFloat("MOCK_SMS_VENDOR_B_FAILURE_RATE", 0.05),
			LatencyMinMs: getEnvInt("MOCK_SMS_VENDOR_B_LATENCY_MIN_MS", 180),
			LatencyMaxMs: getEnvInt("MOCK_SMS_VENDOR_B_LATENCY_MAX_MS", 450),
		},
		WhatsAppVendorA: VendorConfig{
			FailureRate:  getEnvFloat("MOCK_WA_VENDOR_A_FAILURE_RATE", 0.20),
			LatencyMinMs: getEnvInt("MOCK_WA_VENDOR_A_LATENCY_MIN_MS", 60),
			LatencyMaxMs: getEnvInt("MOCK_WA_VENDOR_A_LATENCY_MAX_MS", 180),
		},
		WhatsAppVendorB: VendorConfig{
			FailureRate:  getEnvFloat("MOCK_WA_VENDOR_B_FAILURE_RATE", 0.08),
			LatencyMinMs: getEnvInt("MOCK_WA_VENDOR_B_LATENCY_MIN_MS", 200),
			LatencyMaxMs: getEnvInt("MOCK_WA_VENDOR_B_LATENCY_MAX_MS", 500),
		},
		EmailVendorA: VendorConfig{
			FailureRate:  getEnvFloat("MOCK_EMAIL_VENDOR_A_FAILURE_RATE", 0.10),
			LatencyMinMs: getEnvInt("MOCK_EMAIL_VENDOR_A_LATENCY_MIN_MS", 50),
			LatencyMaxMs: getEnvInt("MOCK_EMAIL_VENDOR_A_LATENCY_MAX_MS", 150),
		},
		EmailVendorB: VendorConfig{
			FailureRate:  getEnvFloat("MOCK_EMAIL_VENDOR_B_FAILURE_RATE", 0.03),
			LatencyMinMs: getEnvInt("MOCK_EMAIL_VENDOR_B_LATENCY_MIN_MS", 150),
			LatencyMaxMs: getEnvInt("MOCK_EMAIL_VENDOR_B_LATENCY_MAX_MS", 400),
		},
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func getEnvFloat(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return n
}
