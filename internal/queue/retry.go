package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Pratanu123/notification-engine/internal/metrics"
	"github.com/Pratanu123/notification-engine/internal/model"
)

const retryKey = "notify:retry"

// Item is a channel delivery scheduled for retry.
type Item struct {
	NotificationID string          `json:"notification_id"`
	Channel        string          `json:"channel"`
	To             string          `json:"to"`
	Message        string          `json:"message"`
	Mode           string          `json:"mode"`
	Attempt        int             `json:"attempt"` // 1-based retry count
	Attempts       []model.Attempt `json:"attempts"`
	EnqueuedAt     time.Time       `json:"enqueued_at"`
}

type Config struct {
	RedisAddr    string
	RedisDB      int
	Workers      int
	MaxRetries   int
	BaseDelay    time.Duration
	MaxDelay     time.Duration
	PollInterval time.Duration
}

func (c Config) withDefaults() Config {
	if c.RedisAddr == "" {
		c.RedisAddr = "localhost:6379"
	}
	if c.Workers <= 0 {
		c.Workers = 5
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = 5
	}
	if c.BaseDelay <= 0 {
		c.BaseDelay = 1 * time.Second
	}
	if c.MaxDelay <= 0 {
		c.MaxDelay = 60 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 200 * time.Millisecond
	}
	return c
}

// Queuer is the retry-queue backend (Redis or in-memory for tests).
type Queuer interface {
	Enqueue(ctx context.Context, item Item) error
	EnqueueImmediate(ctx context.Context, item Item) error
	ClaimDue(ctx context.Context) (*Item, error)
	ContainsNotification(ctx context.Context, notificationID, channel string) (bool, error)
	Depth(ctx context.Context) (int64, error)
	Config() Config
}

// RetryQueue stores pending retries in a Redis sorted set scored by next-run unix millis.
type RetryQueue struct {
	rdb    *redis.Client
	cfg    Config
	logger *slog.Logger
	now    func() time.Time
	rand   *rand.Rand
}

func NewRetryQueue(cfg Config, logger *slog.Logger) (*RetryQueue, error) {
	cfg = cfg.withDefaults()
	if logger == nil {
		logger = slog.Default()
	}
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, DB: cfg.RedisDB})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return &RetryQueue{
		rdb:    rdb,
		cfg:    cfg,
		logger: logger,
		now:    time.Now,
		rand:   rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

func (q *RetryQueue) Close() error {
	return q.rdb.Close()
}

func (q *RetryQueue) Config() Config { return q.cfg }

// Enqueue schedules an item for the given attempt number (1-based).
func (q *RetryQueue) Enqueue(ctx context.Context, item Item) error {
	if item.Attempt <= 0 {
		item.Attempt = 1
	}
	if item.EnqueuedAt.IsZero() {
		item.EnqueuedAt = q.now().UTC()
	}
	delay := Backoff(q.cfg.BaseDelay, q.cfg.MaxDelay, item.Attempt, q.rand)
	score := float64(q.now().Add(delay).UnixMilli())
	payload, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if err := q.rdb.ZAdd(ctx, retryKey, redis.Z{Score: score, Member: string(payload)}).Err(); err != nil {
		return err
	}
	_ = q.refreshDepth(ctx)
	return nil
}

// EnqueueImmediate schedules an item to run as soon as possible (used for DLQ replay).
func (q *RetryQueue) EnqueueImmediate(ctx context.Context, item Item) error {
	if item.Attempt <= 0 {
		item.Attempt = 1
	}
	item.EnqueuedAt = q.now().UTC()
	score := float64(q.now().UnixMilli())
	payload, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if err := q.rdb.ZAdd(ctx, retryKey, redis.Z{Score: score, Member: string(payload)}).Err(); err != nil {
		return err
	}
	_ = q.refreshDepth(ctx)
	return nil
}

var claimScript = redis.NewScript(`
local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #items == 0 then
  return nil
end
redis.call('ZREM', KEYS[1], items[1])
return items[1]
`)

// ClaimDue pops one due item (score <= now). Returns nil,nil when empty.
func (q *RetryQueue) ClaimDue(ctx context.Context) (*Item, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := fmt.Sprintf("%d", q.now().UnixMilli())
	res, err := claimScript.Run(ctx, q.rdb, []string{retryKey}, now).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	raw, ok := res.(string)
	if !ok {
		return nil, fmt.Errorf("unexpected claim type %T", res)
	}
	var item Item
	if err := json.Unmarshal([]byte(raw), &item); err != nil {
		return nil, err
	}
	_ = q.refreshDepth(ctx)
	return &item, nil
}

func (q *RetryQueue) Depth(ctx context.Context) (int64, error) {
	n, err := q.rdb.ZCard(ctx, retryKey).Result()
	if err != nil {
		return 0, err
	}
	metrics.RetryQueueDepth.Set(float64(n))
	return n, nil
}

func (q *RetryQueue) refreshDepth(ctx context.Context) error {
	_, err := q.Depth(ctx)
	return err
}

// ContainsNotification reports whether any retry item exists for the notification+channel.
func (q *RetryQueue) ContainsNotification(ctx context.Context, notificationID, channel string) (bool, error) {
	members, err := q.rdb.ZRange(ctx, retryKey, 0, -1).Result()
	if err != nil {
		return false, err
	}
	for _, m := range members {
		var item Item
		if err := json.Unmarshal([]byte(m), &item); err != nil {
			continue
		}
		if item.NotificationID == notificationID && item.Channel == channel {
			return true, nil
		}
	}
	return false, nil
}

// Backoff returns exponential delay with jitter for the given 1-based attempt.
// delay = min(max, base*2^(attempt-1)) + random jitter in [0, base), then capped at max.
func Backoff(base, max time.Duration, attempt int, r *rand.Rand) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if r == nil {
		r = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	exp := float64(base) * math.Pow(2, float64(attempt-1))
	if exp > float64(max) {
		exp = float64(max)
	}
	jitter := r.Float64() * float64(base)
	total := time.Duration(exp + jitter)
	if total > max {
		return max
	}
	return total
}

// ExceedsMaxRetries reports whether the attempt has reached the retry cap.
func ExceedsMaxRetries(attempt, maxRetries int) bool {
	return attempt >= maxRetries
}

// Handler processes a claimed retry item.
type Handler func(ctx context.Context, item Item) error

// WorkerPool polls the retry queue and processes items with graceful shutdown.
type WorkerPool struct {
	queue   Queuer
	handler Handler
	logger  *slog.Logger
	cfg     Config

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewWorkerPool(queue Queuer, handler Handler, logger *slog.Logger) *WorkerPool {
	if logger == nil {
		logger = slog.Default()
	}
	return &WorkerPool{queue: queue, handler: handler, logger: logger, cfg: queue.Config()}
}

func (p *WorkerPool) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	n := p.cfg.Workers
	for i := 0; i < n; i++ {
		p.wg.Add(1)
		go p.loop(ctx, i)
	}
	p.logger.Info("retry workers started", "workers", n)
}

// Stop stops claiming new work and waits for in-flight handlers to finish.
func (p *WorkerPool) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
	p.wg.Wait()
	p.logger.Info("retry workers stopped")
}

func (p *WorkerPool) loop(ctx context.Context, id int) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			item, err := p.queue.ClaimDue(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				p.logger.Error("claim retry", "worker", id, "err", err)
				continue
			}
			if item == nil {
				continue
			}
			metrics.RetryAttempts.WithLabelValues(item.Channel).Inc()
			// Detached context: shutdown waits for in-flight work without cancelling it.
			workCtx, workCancel := context.WithTimeout(context.Background(), 60*time.Second)
			err = p.handler(workCtx, *item)
			workCancel()
			if err != nil {
				p.logger.Error("retry handler", "worker", id, "notification_id", item.NotificationID, "channel", item.Channel, "err", err)
			}
		}
	}
}
