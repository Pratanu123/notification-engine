package queue

import (
	"context"
	"math/rand"
	"sync"
	"time"
)

// MemoryQueue is an in-memory Queuer for unit tests (no Redis).
type MemoryQueue struct {
	cfg Config
	mu  sync.Mutex
	// entries keyed by opaque id; score is next-run unix milli
	entries map[string]memEntry
	seq     int64
	now     func() time.Time
	rand    *rand.Rand
}

type memEntry struct {
	item  Item
	score int64
}

func NewMemoryQueue(cfg Config) *MemoryQueue {
	cfg = cfg.withDefaults()
	return &MemoryQueue{
		cfg:     cfg,
		entries: make(map[string]memEntry),
		now:     time.Now,
		rand:    rand.New(rand.NewSource(1)),
	}
}

func (q *MemoryQueue) Config() Config { return q.cfg }

func (q *MemoryQueue) SetNow(now func() time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.now = now
}

func (q *MemoryQueue) Enqueue(ctx context.Context, item Item) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if item.Attempt <= 0 {
		item.Attempt = 1
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if item.EnqueuedAt.IsZero() {
		item.EnqueuedAt = q.now().UTC()
	}
	delay := Backoff(q.cfg.BaseDelay, q.cfg.MaxDelay, item.Attempt, q.rand)
	score := q.now().Add(delay).UnixMilli()
	q.seq++
	key := formatKey(q.seq)
	q.entries[key] = memEntry{item: item, score: score}
	return nil
}

func (q *MemoryQueue) EnqueueImmediate(ctx context.Context, item Item) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if item.Attempt <= 0 {
		item.Attempt = 1
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	item.EnqueuedAt = q.now().UTC()
	score := q.now().UnixMilli()
	q.seq++
	key := formatKey(q.seq)
	q.entries[key] = memEntry{item: item, score: score}
	return nil
}

func (q *MemoryQueue) ClaimDue(ctx context.Context) (*Item, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now().UnixMilli()
	var (
		bestKey string
		best    memEntry
		found   bool
	)
	for k, e := range q.entries {
		if e.score > now {
			continue
		}
		if !found || e.score < best.score || (e.score == best.score && k < bestKey) {
			bestKey = k
			best = e
			found = true
		}
	}
	if !found {
		return nil, nil
	}
	delete(q.entries, bestKey)
	item := best.item
	return &item, nil
}

func (q *MemoryQueue) Depth(ctx context.Context) (int64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int64(len(q.entries)), nil
}

func (q *MemoryQueue) ContainsNotification(ctx context.Context, notificationID, channel string) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, e := range q.entries {
		if e.item.NotificationID == notificationID && e.item.Channel == channel {
			return true, nil
		}
	}
	return false, nil
}

func formatKey(seq int64) string {
	return time.Unix(0, seq).Format("20060102150405.000000000")
}
