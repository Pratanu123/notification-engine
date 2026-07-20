package store

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Pratanu123/notification-engine/internal/metrics"
	"github.com/Pratanu123/notification-engine/internal/model"
)

// MemoryStore is an in-memory NotificationStore for unit tests (no Postgres).
type MemoryStore struct {
	mu            sync.Mutex
	notifications map[string]*model.Notification
	byIdempotency map[string]string
	dlq           map[string]*model.DLQEntry
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		notifications: make(map[string]*model.Notification),
		byIdempotency: make(map[string]string),
		dlq:           make(map[string]*model.DLQEntry),
	}
}

func (s *MemoryStore) CreatePending(ctx context.Context, n *model.Notification) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *n
	cp.Channels = map[string]model.ChannelResult{}
	for _, ch := range n.RequestedChannels {
		cp.Channels[ch] = model.ChannelResult{Status: model.StatusPending, Attempts: []model.Attempt{}}
	}
	s.notifications[n.ID] = &cp
	if n.IdempotencyKey != "" {
		s.byIdempotency[n.IdempotencyKey] = n.ID
	}
	return nil
}

func (s *MemoryStore) Get(ctx context.Context, id string) (*model.Notification, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.notifications[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *n
	cp.Channels = cloneChannels(n.Channels)
	return &cp, nil
}

func (s *MemoryStore) GetByIdempotencyKey(ctx context.Context, key string) (*model.Notification, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.byIdempotency[key]
	if !ok {
		return nil, ErrNotFound
	}
	n := s.notifications[id]
	cp := *n
	cp.Channels = cloneChannels(n.Channels)
	return &cp, nil
}

func (s *MemoryStore) SaveResults(ctx context.Context, id, overall string, channels map[string]model.ChannelResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.notifications[id]
	if !ok {
		return ErrNotFound
	}
	n.OverallStatus = overall
	n.Channels = cloneChannels(channels)
	n.UpdatedAt = time.Now().UTC()
	return nil
}

func (s *MemoryStore) SaveChannelResult(ctx context.Context, id, channel string, result model.ChannelResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.notifications[id]
	if !ok {
		return ErrNotFound
	}
	if n.Channels == nil {
		n.Channels = map[string]model.ChannelResult{}
	}
	n.Channels[channel] = result
	n.OverallStatus = aggregateStatuses(n.Channels)
	n.UpdatedAt = time.Now().UTC()
	return nil
}

func (s *MemoryStore) InsertDLQ(ctx context.Context, entry *model.DLQEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry.ID == "" {
		entry.ID = uuid.NewString()
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	}
	cp := *entry
	s.dlq[entry.ID] = &cp
	metrics.DLQEntries.Inc()
	var open int
	for _, e := range s.dlq {
		if !e.Replayed {
			open++
		}
	}
	metrics.DLQSize.Set(float64(open))
	return nil
}

func (s *MemoryStore) ListDLQ(ctx context.Context, limit int) ([]model.DLQEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]model.DLQEntry, 0, len(s.dlq))
	for _, e := range s.dlq {
		out = append(out, *e)
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemoryStore) GetDLQ(ctx context.Context, id string) (*model.DLQEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.dlq[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *e
	return &cp, nil
}

func (s *MemoryStore) MarkDLQReplayed(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.dlq[id]
	if !ok {
		return ErrNotFound
	}
	e.Replayed = true
	return nil
}

func cloneChannels(in map[string]model.ChannelResult) map[string]model.ChannelResult {
	out := make(map[string]model.ChannelResult, len(in))
	for k, v := range in {
		cp := v
		if v.Attempts != nil {
			cp.Attempts = append([]model.Attempt{}, v.Attempts...)
		}
		out[k] = cp
	}
	return out
}

func aggregateStatuses(results map[string]model.ChannelResult) string {
	delivered, failed, retrying := 0, 0, 0
	for _, r := range results {
		switch r.Status {
		case model.StatusDelivered:
			delivered++
		case model.StatusRetrying:
			retrying++
		default:
			failed++
		}
	}
	n := len(results)
	if n == 0 {
		return model.StatusFailed
	}
	if retrying > 0 {
		if delivered > 0 {
			return model.StatusPartiallyDelivered
		}
		return model.StatusProcessing
	}
	switch {
	case delivered == n:
		return model.StatusDelivered
	case failed == n:
		return model.StatusFailed
	default:
		return model.StatusPartiallyDelivered
	}
}
