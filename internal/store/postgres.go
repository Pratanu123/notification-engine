package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Pratanu123/notification-engine/internal/metrics"
	"github.com/Pratanu123/notification-engine/internal/model"
)

var ErrNotFound = errors.New("notification not found")

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, databaseURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Migrate(ctx context.Context, dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read migrations dir: %w", err)
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(files)
	for _, path := range files {
		sqlBytes, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", path, err)
		}
		if _, err := s.pool.Exec(ctx, string(sqlBytes)); err != nil {
			return fmt.Errorf("apply migration %s: %w", path, err)
		}
	}
	return nil
}

func (s *Store) CreatePending(ctx context.Context, n *model.Notification) error {
	var idem *string
	if n.IdempotencyKey != "" {
		k := n.IdempotencyKey
		idem = &k
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO notifications (id, overall_status, recipient, message, mode, requested_channels, idempotency_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, n.ID, n.OverallStatus, n.To, n.Message, n.Mode, n.RequestedChannels, idem, n.CreatedAt, n.UpdatedAt)
	if err != nil {
		return fmt.Errorf("insert notification: %w", err)
	}

	for _, ch := range n.RequestedChannels {
		crID := uuid.NewString()
		_, err := s.pool.Exec(ctx, `
			INSERT INTO channel_results (id, notification_id, channel, status, vendor, attempts, retry_count, in_retry_queue, in_dlq, created_at, updated_at)
			VALUES ($1, $2, $3, $4, NULL, '[]'::jsonb, 0, FALSE, FALSE, $5, $6)
		`, crID, n.ID, ch, model.StatusPending, n.CreatedAt, n.UpdatedAt)
		if err != nil {
			return fmt.Errorf("insert channel_result %s: %w", ch, err)
		}
	}
	return nil
}

func (s *Store) SaveResults(ctx context.Context, id, overall string, channels map[string]model.ChannelResult) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	now := time.Now().UTC()
	_, err = tx.Exec(ctx, `
		UPDATE notifications SET overall_status = $2, updated_at = $3 WHERE id = $1
	`, id, overall, now)
	if err != nil {
		return fmt.Errorf("update notification: %w", err)
	}

	for ch, result := range channels {
		if err := upsertChannelResult(ctx, tx, id, ch, result, now); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func (s *Store) SaveChannelResult(ctx context.Context, id, channel string, result model.ChannelResult) error {
	now := time.Now().UTC()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if err := upsertChannelResult(ctx, tx, id, channel, result, now); err != nil {
		return err
	}

	// Recompute overall from all channel rows.
	rows, err := tx.Query(ctx, `
		SELECT status FROM channel_results WHERE notification_id = $1
	`, id)
	if err != nil {
		return err
	}
	results := map[string]model.ChannelResult{}
	i := 0
	for rows.Next() {
		var status string
		if err := rows.Scan(&status); err != nil {
			rows.Close()
			return err
		}
		key := fmt.Sprintf("%d", i)
		i++
		results[key] = model.ChannelResult{Status: status}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	overall := aggregateFromStatuses(results)
	_, err = tx.Exec(ctx, `UPDATE notifications SET overall_status = $2, updated_at = $3 WHERE id = $1`, id, overall, now)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func upsertChannelResult(ctx context.Context, tx pgx.Tx, id, ch string, result model.ChannelResult, now time.Time) error {
	attemptsJSON, err := json.Marshal(result.Attempts)
	if err != nil {
		return fmt.Errorf("marshal attempts: %w", err)
	}
	var vendor *string
	if result.Vendor != "" {
		v := result.Vendor
		vendor = &v
	}
	tag, err := tx.Exec(ctx, `
		UPDATE channel_results
		SET status = $3, vendor = $4, attempts = $5, retry_count = $6,
		    in_retry_queue = $7, in_dlq = $8, updated_at = $9
		WHERE notification_id = $1 AND channel = $2
	`, id, ch, result.Status, vendor, attemptsJSON, result.RetryCount, result.InRetryQueue, result.InDLQ, now)
	if err != nil {
		return fmt.Errorf("update channel_result %s: %w", ch, err)
	}
	if tag.RowsAffected() == 0 {
		crID := uuid.NewString()
		_, err = tx.Exec(ctx, `
			INSERT INTO channel_results
			  (id, notification_id, channel, status, vendor, attempts, retry_count, in_retry_queue, in_dlq, created_at, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		`, crID, id, ch, result.Status, vendor, attemptsJSON, result.RetryCount, result.InRetryQueue, result.InDLQ, now, now)
		if err != nil {
			return fmt.Errorf("insert missing channel_result %s: %w", ch, err)
		}
	}
	return nil
}

func aggregateFromStatuses(results map[string]model.ChannelResult) string {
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

func (s *Store) Get(ctx context.Context, id string) (*model.Notification, error) {
	n := &model.Notification{Channels: map[string]model.ChannelResult{}}

	var idem *string
	err := s.pool.QueryRow(ctx, `
		SELECT id, overall_status, recipient, message, mode, requested_channels, idempotency_key, created_at, updated_at
		FROM notifications WHERE id = $1
	`, id).Scan(
		&n.ID, &n.OverallStatus, &n.To, &n.Message, &n.Mode, &n.RequestedChannels, &idem, &n.CreatedAt, &n.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("select notification: %w", err)
	}
	if idem != nil {
		n.IdempotencyKey = *idem
	}

	rows, err := s.pool.Query(ctx, `
		SELECT channel, status, vendor, attempts, retry_count, in_retry_queue, in_dlq
		FROM channel_results WHERE notification_id = $1
		ORDER BY channel
	`, id)
	if err != nil {
		return nil, fmt.Errorf("select channel_results: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			channel      string
			status       string
			vendor       *string
			raw          []byte
			retryCount   int
			inRetryQueue bool
			inDLQ        bool
		)
		if err := rows.Scan(&channel, &status, &vendor, &raw, &retryCount, &inRetryQueue, &inDLQ); err != nil {
			return nil, fmt.Errorf("scan channel_result: %w", err)
		}
		cr := model.ChannelResult{
			Status:       status,
			Attempts:     []model.Attempt{},
			RetryCount:   retryCount,
			InRetryQueue: inRetryQueue,
			InDLQ:        inDLQ,
		}
		if vendor != nil {
			cr.Vendor = *vendor
		}
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &cr.Attempts)
		}
		n.Channels[channel] = cr
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return n, nil
}

func (s *Store) GetByIdempotencyKey(ctx context.Context, key string) (*model.Notification, error) {
	var id string
	err := s.pool.QueryRow(ctx, `
		SELECT id FROM notifications WHERE idempotency_key = $1
	`, key).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, id)
}

func (s *Store) InsertDLQ(ctx context.Context, entry *model.DLQEntry) error {
	if entry.ID == "" {
		entry.ID = uuid.NewString()
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	}
	attemptsJSON, err := json.Marshal(entry.Attempts)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO dlq_entries
		  (id, notification_id, channel, recipient, message, mode, attempts, failure_reason, replayed, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
	`, entry.ID, entry.NotificationID, entry.Channel, entry.Recipient, entry.Message, entry.Mode,
		attemptsJSON, entry.FailureReason, entry.Replayed, entry.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert dlq: %w", err)
	}
	metrics.DLQEntries.Inc()
	_ = s.refreshDLQMetric(ctx)
	return nil
}

func (s *Store) ListDLQ(ctx context.Context, limit int) ([]model.DLQEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, notification_id, channel, recipient, message, mode, attempts, failure_reason, replayed, created_at
		FROM dlq_entries
		ORDER BY created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.DLQEntry
	for rows.Next() {
		var e model.DLQEntry
		var raw []byte
		if err := rows.Scan(&e.ID, &e.NotificationID, &e.Channel, &e.Recipient, &e.Message, &e.Mode,
			&raw, &e.FailureReason, &e.Replayed, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.Attempts = []model.Attempt{}
		_ = json.Unmarshal(raw, &e.Attempts)
		out = append(out, e)
	}
	_ = s.refreshDLQMetric(ctx)
	return out, rows.Err()
}

func (s *Store) GetDLQ(ctx context.Context, id string) (*model.DLQEntry, error) {
	var e model.DLQEntry
	var raw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT id, notification_id, channel, recipient, message, mode, attempts, failure_reason, replayed, created_at
		FROM dlq_entries WHERE id = $1
	`, id).Scan(&e.ID, &e.NotificationID, &e.Channel, &e.Recipient, &e.Message, &e.Mode,
		&raw, &e.FailureReason, &e.Replayed, &e.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	e.Attempts = []model.Attempt{}
	_ = json.Unmarshal(raw, &e.Attempts)
	return &e, nil
}

func (s *Store) MarkDLQReplayed(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE dlq_entries SET replayed = TRUE WHERE id = $1`, id)
	if err != nil {
		return err
	}
	_ = s.refreshDLQMetric(ctx)
	return nil
}

func (s *Store) refreshDLQMetric(ctx context.Context) error {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM dlq_entries WHERE replayed = FALSE`).Scan(&n)
	if err != nil {
		return err
	}
	metrics.DLQSize.Set(float64(n))
	return nil
}
