package service

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Pratanu123/notification-engine/internal/dispatch"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/queue"
	"github.com/Pratanu123/notification-engine/internal/store"
)

// Notifier coordinates initial dispatch, retries, and DLQ.
type Notifier struct {
	store      *store.Store
	engine     *dispatch.Engine
	retries    *queue.RetryQueue
	maxRetries int
	logger     *slog.Logger
}

func NewNotifier(st *store.Store, engine *dispatch.Engine, retries *queue.RetryQueue, maxRetries int, logger *slog.Logger) *Notifier {
	if logger == nil {
		logger = slog.Default()
	}
	if maxRetries <= 0 {
		maxRetries = 5
	}
	return &Notifier{store: st, engine: engine, retries: retries, maxRetries: maxRetries, logger: logger}
}

// RunInitialDispatch dispatches all channels and enqueues failures for retry.
func (n *Notifier) RunInitialDispatch(ctx context.Context, id string, channels []string, mode, to, message string) {
	results, _ := n.engine.Dispatch(ctx, channels, mode, to, message)

	for ch, result := range results {
		if result.Status == model.StatusDelivered {
			continue
		}
		// Immediate vendor attempts exhausted — schedule async retry.
		result.Status = model.StatusRetrying
		result.InRetryQueue = true
		result.InDLQ = false
		results[ch] = result

		item := queue.Item{
			NotificationID: id,
			Channel:        ch,
			To:             to,
			Message:        message,
			Mode:           mode,
			Attempt:        1,
			Attempts:       append([]model.Attempt{}, result.Attempts...),
		}
		if err := n.retries.Enqueue(ctx, item); err != nil {
			n.logger.Error("enqueue retry", "id", id, "channel", ch, "err", err)
			result.Status = model.StatusFailed
			result.InRetryQueue = false
			results[ch] = result
		}
	}

	overall := dispatch.AggregateStatus(results)
	if err := n.store.SaveResults(ctx, id, overall, results); err != nil {
		n.logger.Error("save results", "id", id, "err", err)
	}
}

// HandleRetry is the retry worker callback.
func (n *Notifier) HandleRetry(ctx context.Context, item queue.Item) error {
	result := n.engine.DispatchChannel(ctx, item.Channel, item.Mode, item.To, item.Message)

	// Preserve history across retries.
	merged := append(append([]model.Attempt{}, item.Attempts...), result.Attempts...)
	result.Attempts = merged
	result.RetryCount = item.Attempt

	if result.Status == model.StatusDelivered {
		result.InRetryQueue = false
		result.InDLQ = false
		return n.store.SaveChannelResult(ctx, item.NotificationID, item.Channel, result)
	}

	if item.Attempt >= n.maxRetries {
		return n.moveToDLQ(ctx, item, result, fmt.Sprintf("exhausted %d retries", n.maxRetries))
	}

	// Schedule next retry.
	next := item
	next.Attempt = item.Attempt + 1
	next.Attempts = merged
	result.Status = model.StatusRetrying
	result.InRetryQueue = true
	result.InDLQ = false
	if err := n.store.SaveChannelResult(ctx, item.NotificationID, item.Channel, result); err != nil {
		n.logger.Error("save retrying status", "err", err)
	}
	return n.retries.Enqueue(ctx, next)
}

func (n *Notifier) moveToDLQ(ctx context.Context, item queue.Item, result model.ChannelResult, reason string) error {
	result.Status = model.StatusFailed
	result.InRetryQueue = false
	result.InDLQ = true
	result.RetryCount = item.Attempt
	if err := n.store.SaveChannelResult(ctx, item.NotificationID, item.Channel, result); err != nil {
		return err
	}

	entry := &model.DLQEntry{
		NotificationID: item.NotificationID,
		Channel:        item.Channel,
		Recipient:      item.To,
		Message:        item.Message,
		Mode:           item.Mode,
		Attempts:       result.Attempts,
		FailureReason:  reason,
	}
	return n.store.InsertDLQ(ctx, entry)
}

// ReplayDLQ re-queues a DLQ entry into the retry queue.
func (n *Notifier) ReplayDLQ(ctx context.Context, dlqID string) (*model.DLQEntry, error) {
	entry, err := n.store.GetDLQ(ctx, dlqID)
	if err != nil {
		return nil, err
	}

	item := queue.Item{
		NotificationID: entry.NotificationID,
		Channel:        entry.Channel,
		To:             entry.Recipient,
		Message:        entry.Message,
		Mode:           entry.Mode,
		Attempt:        1,
		Attempts:       append([]model.Attempt{}, entry.Attempts...),
	}
	if err := n.retries.EnqueueImmediate(ctx, item); err != nil {
		return nil, err
	}

	result := model.ChannelResult{
		Status:       model.StatusRetrying,
		Attempts:     entry.Attempts,
		RetryCount:   0,
		InRetryQueue: true,
		InDLQ:        false,
	}
	if err := n.store.SaveChannelResult(ctx, entry.NotificationID, entry.Channel, result); err != nil {
		return nil, err
	}
	if err := n.store.MarkDLQReplayed(ctx, dlqID); err != nil {
		return nil, err
	}
	entry.Replayed = true
	return entry, nil
}
