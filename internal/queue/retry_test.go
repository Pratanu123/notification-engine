package queue_test

import (
	"context"
	"log/slog"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/queue"
)

func TestBackoffIncreasesAndCaps(t *testing.T) {
	// Zero jitter so exponential growth is strictly monotonic.
	r := rand.New(zeroSource{})
	base := 100 * time.Millisecond
	max := 800 * time.Millisecond

	d1 := queue.Backoff(base, max, 1, r)
	d2 := queue.Backoff(base, max, 2, r)
	d3 := queue.Backoff(base, max, 3, r)
	d10 := queue.Backoff(base, max, 10, r)

	assert.Equal(t, 100*time.Millisecond, d1)
	assert.Equal(t, 200*time.Millisecond, d2)
	assert.Equal(t, 400*time.Millisecond, d3)
	assert.Equal(t, max, d10, "must cap at max delay")
}

type zeroSource struct{}

func (zeroSource) Int63() int64 { return 0 }
func (zeroSource) Seed(int64)   {}

func TestBackoffJitterVaries(t *testing.T) {
	base := 100 * time.Millisecond
	max := time.Minute
	seen := map[time.Duration]struct{}{}
	r := rand.New(rand.NewSource(42))
	for i := 0; i < 40; i++ {
		d := queue.Backoff(base, max, 2, r)
		seen[d] = struct{}{}
	}
	assert.Greater(t, len(seen), 1, "jitter must produce varying delays for same attempt")
}

func TestExceedsMaxRetriesRoutesToDLQ(t *testing.T) {
	assert.False(t, queue.ExceedsMaxRetries(2, 5))
	assert.True(t, queue.ExceedsMaxRetries(5, 5))
	assert.True(t, queue.ExceedsMaxRetries(6, 5))

	mem := queue.NewMemoryQueue(queue.Config{
		Workers: 1, MaxRetries: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, PollInterval: time.Millisecond,
	})
	// Simulate router decision used by the notifier.
	var dlq []queue.Item
	var requeued int

	route := func(item queue.Item, dispatchOK bool) {
		if dispatchOK {
			return
		}
		if queue.ExceedsMaxRetries(item.Attempt, mem.Config().MaxRetries) {
			dlq = append(dlq, item)
			return
		}
		item.Attempt++
		require.NoError(t, mem.Enqueue(context.Background(), item))
		requeued++
	}

	item := queue.Item{NotificationID: "n1", Channel: "sms", Attempt: 3, Attempts: []model.Attempt{}}
	route(item, false)
	assert.Len(t, dlq, 1)
	assert.Equal(t, 0, requeued)

	depth, err := mem.Depth(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(0), depth, "DLQ path must not re-queue")
}

func TestWorkerPoolGracefulShutdown(t *testing.T) {
	mem := queue.NewMemoryQueue(queue.Config{
		Workers:      2,
		MaxRetries:   5,
		BaseDelay:    time.Millisecond,
		MaxDelay:     time.Millisecond,
		PollInterval: 10 * time.Millisecond,
	})
	require.NoError(t, mem.EnqueueImmediate(context.Background(), queue.Item{
		NotificationID: "in-flight", Channel: "sms", Attempt: 1,
	}))

	var (
		started   atomic.Int32
		finished  atomic.Int32
		gate      = make(chan struct{})
		startedCh = make(chan struct{})
		once      sync.Once
	)

	handler := func(ctx context.Context, item queue.Item) error {
		started.Add(1)
		once.Do(func() { close(startedCh) })
		<-gate // block until test releases
		finished.Add(1)
		return nil
	}

	pool := queue.NewWorkerPool(mem, handler, slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))
	pool.Start()

	select {
	case <-startedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never started in-flight item")
	}

	// Signal shutdown while work is mid-flight.
	done := make(chan struct{})
	go func() {
		pool.Stop()
		close(done)
	}()

	// Enqueue more work after shutdown signal — must not be processed.
	time.Sleep(30 * time.Millisecond)
	require.NoError(t, mem.EnqueueImmediate(context.Background(), queue.Item{
		NotificationID: "after-stop", Channel: "sms", Attempt: 1,
	}))

	// Allow in-flight handler to finish.
	close(gate)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return — in-flight work not awaited")
	}

	assert.Equal(t, int32(1), started.Load())
	assert.Equal(t, int32(1), finished.Load(), "in-flight work must complete")

	// Give a brief window; nothing should claim the post-stop item.
	time.Sleep(50 * time.Millisecond)
	ok, err := mem.ContainsNotification(context.Background(), "after-stop", "sms")
	require.NoError(t, err)
	assert.True(t, ok, "item enqueued after shutdown must remain unclaimed")
}
