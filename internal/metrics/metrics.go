package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Pratanu123/notification-engine/internal/breaker"
)

var (
	NotifyRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notify_requests_total",
		Help: "Total notification requests accepted, labeled by channel and priority",
	}, []string{"channel", "priority"})

	NotifyDispatchDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "notify_dispatch_duration_seconds",
		Help:    "End-to-end dispatch duration per channel until final channel status",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"channel"})

	VendorCalls = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "vendor_calls_total",
		Help: "Vendor send attempts labeled by vendor and result (success|failure)",
	}, []string{"vendor", "result"})

	VendorCallDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "vendor_call_duration_seconds",
		Help:    "Vendor send latency in seconds",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	}, []string{"vendor"})

	// CircuitBreakerState: 0=closed, 1=half_open, 2=open (updated on state change only).
	CircuitBreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "circuit_breaker_state",
		Help: "Circuit breaker state per vendor (0=closed, 1=half_open, 2=open)",
	}, []string{"vendor"})

	RetryQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "retry_queue_depth",
		Help: "Current number of items waiting in the retry queue",
	})

	RetryAttempts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "retry_attempts_total",
		Help: "Retry dispatch attempts labeled by channel",
	}, []string{"channel"})

	DLQSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "dlq_size",
		Help: "Current number of unreplayed DLQ entries",
	})

	DLQEntries = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dlq_entries_total",
		Help: "Cumulative DLQ entries created (does not decrease on replay)",
	})
)

// BreakerGaugeValue maps breaker states to the Prometheus encoding.
func BreakerGaugeValue(s breaker.State) float64 {
	switch s {
	case breaker.Closed:
		return 0
	case breaker.HalfOpen:
		return 1
	case breaker.Open:
		return 2
	default:
		return -1
	}
}

// SetBreakerState updates the circuit_breaker_state gauge for a vendor.
func SetBreakerState(vendor string, s breaker.State) {
	CircuitBreakerState.WithLabelValues(vendor).Set(BreakerGaugeValue(s))
}
