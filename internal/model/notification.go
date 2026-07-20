package model

import "time"

const (
	ChannelSMS      = "sms"
	ChannelWhatsApp = "whatsapp"
	ChannelEmail    = "email"

	ModeSequential = "sequential"
	ModeFanout     = "fanout"

	StatusPending            = "pending"
	StatusProcessing         = "processing"
	StatusDelivered          = "delivered"
	StatusFailed             = "failed"
	StatusPartiallyDelivered = "partially_delivered"
	StatusRetrying           = "retrying"
)

// NotifyRequest is the body for POST /notify.
// Prefer Channels (list). Channel (singular) is kept for backward compatibility.
type NotifyRequest struct {
	Channels       []string `json:"channels"`
	Channel        string   `json:"channel"`
	To             string   `json:"to"`
	Message        string   `json:"message"`
	Mode           string   `json:"mode"` // sequential | fanout
	Priority       string   `json:"priority,omitempty"` // critical | high | normal | low
	IdempotencyKey string   `json:"idempotency_key,omitempty"`
}

// ResolvedChannels returns the channel list, falling back to singular channel.
func (r NotifyRequest) ResolvedChannels() []string {
	if len(r.Channels) > 0 {
		return r.Channels
	}
	if r.Channel != "" {
		return []string{r.Channel}
	}
	return nil
}

type Attempt struct {
	Vendor    string    `json:"vendor"`
	Success   bool      `json:"success"`
	Error     string    `json:"error,omitempty"`
	LatencyMs int64     `json:"latency_ms"`
	Skipped   bool      `json:"skipped,omitempty"`
	At        time.Time `json:"at"`
}

type ChannelResult struct {
	Status       string    `json:"status"`
	Vendor       string    `json:"vendor,omitempty"`
	Attempts     []Attempt `json:"attempts"`
	RetryCount   int       `json:"retry_count"`
	InRetryQueue bool      `json:"in_retry_queue"`
	InDLQ        bool      `json:"in_dlq"`
}

type Notification struct {
	ID                string                   `json:"id"`
	OverallStatus     string                   `json:"overall_status"`
	To                string                   `json:"to"`
	Message           string                   `json:"message"`
	Mode              string                   `json:"mode"`
	IdempotencyKey    string                   `json:"idempotency_key,omitempty"`
	RequestedChannels []string                 `json:"requested_channels"`
	Channels          map[string]ChannelResult `json:"channels"`
	CreatedAt         time.Time                `json:"created_at"`
	UpdatedAt         time.Time                `json:"updated_at"`
}

type NotifyResponse struct {
	ID            string `json:"id"`
	OverallStatus string `json:"overall_status"`
}

type GetNotifyResponse struct {
	ID            string                   `json:"id"`
	OverallStatus string                   `json:"overall_status"`
	To            string                   `json:"to,omitempty"`
	Message       string                   `json:"message,omitempty"`
	Mode          string                   `json:"mode,omitempty"`
	Channels      map[string]ChannelResult `json:"channels"`
	CreatedAt     time.Time                `json:"created_at,omitempty"`
	UpdatedAt     time.Time                `json:"updated_at,omitempty"`
}

type DLQEntry struct {
	ID             string    `json:"id"`
	NotificationID string    `json:"notification_id"`
	Channel        string    `json:"channel"`
	Recipient      string    `json:"recipient"`
	Message        string    `json:"message"`
	Mode           string    `json:"mode"`
	Attempts       []Attempt `json:"attempts"`
	FailureReason  string    `json:"failure_reason"`
	Replayed       bool      `json:"replayed"`
	CreatedAt      time.Time `json:"created_at"`
}
