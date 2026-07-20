package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	BreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "notification_breaker_state",
		Help: "Circuit breaker state per vendor (0=closed, 1=open, 2=half_open)",
	}, []string{"vendor"})

	RetryQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "notification_retry_queue_depth",
		Help: "Number of items currently in the retry queue",
	})

	DLQSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "notification_dlq_size",
		Help: "Number of entries in the dead-letter queue",
	})

	RetryAttempts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "notification_retry_attempts_total",
		Help: "Total retry dispatch attempts",
	})

	DeliverySuccess = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_delivery_success_total",
		Help: "Successful vendor deliveries",
	}, []string{"vendor"})

	DeliveryFailure = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_delivery_failure_total",
		Help: "Failed vendor deliveries (includes breaker skips recorded as failures only when attempted)",
	}, []string{"vendor"})

	BreakerSkips = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_breaker_skips_total",
		Help: "Calls skipped because vendor breaker was open",
	}, []string{"vendor"})
)
