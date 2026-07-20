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
)

// NotifyRequest is the body for POST /notify.
// Prefer Channels (list). Channel (singular) is kept for backward compatibility.
type NotifyRequest struct {
	Channels []string `json:"channels"`
	Channel  string   `json:"channel"`
	To       string   `json:"to"`
	Message  string   `json:"message"`
	Mode     string   `json:"mode"` // sequential | fanout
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
	At        time.Time `json:"at"`
}

type ChannelResult struct {
	Status   string    `json:"status"`
	Vendor   string    `json:"vendor,omitempty"`
	Attempts []Attempt `json:"attempts"`
}

type Notification struct {
	ID                 string                   `json:"id"`
	OverallStatus      string                   `json:"overall_status"`
	To                 string                   `json:"to"`
	Message            string                   `json:"message"`
	Mode               string                   `json:"mode"`
	RequestedChannels  []string                 `json:"requested_channels"`
	Channels           map[string]ChannelResult `json:"channels"`
	CreatedAt          time.Time                `json:"created_at"`
	UpdatedAt          time.Time                `json:"updated_at"`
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
