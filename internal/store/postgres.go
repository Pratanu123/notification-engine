package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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

func (s *Store) Migrate(ctx context.Context, path string) error {
	sqlBytes, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read migration: %w", err)
	}
	_, err = s.pool.Exec(ctx, string(sqlBytes))
	if err != nil {
		return fmt.Errorf("apply migration: %w", err)
	}
	return nil
}

func (s *Store) CreatePending(ctx context.Context, n *model.Notification) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO notifications (id, overall_status, recipient, message, mode, requested_channels, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, n.ID, n.OverallStatus, n.To, n.Message, n.Mode, n.RequestedChannels, n.CreatedAt, n.UpdatedAt)
	if err != nil {
		return fmt.Errorf("insert notification: %w", err)
	}

	for _, ch := range n.RequestedChannels {
		crID := uuid.NewString()
		_, err := s.pool.Exec(ctx, `
			INSERT INTO channel_results (id, notification_id, channel, status, vendor, attempts, created_at, updated_at)
			VALUES ($1, $2, $3, $4, NULL, '[]'::jsonb, $5, $6)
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
			SET status = $3, vendor = $4, attempts = $5, updated_at = $6
			WHERE notification_id = $1 AND channel = $2
		`, id, ch, result.Status, vendor, attemptsJSON, now)
		if err != nil {
			return fmt.Errorf("update channel_result %s: %w", ch, err)
		}
		if tag.RowsAffected() == 0 {
			crID := uuid.NewString()
			_, err = tx.Exec(ctx, `
				INSERT INTO channel_results (id, notification_id, channel, status, vendor, attempts, created_at, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			`, crID, id, ch, result.Status, vendor, attemptsJSON, now, now)
			if err != nil {
				return fmt.Errorf("insert missing channel_result %s: %w", ch, err)
			}
		}
	}

	return tx.Commit(ctx)
}

func (s *Store) Get(ctx context.Context, id string) (*model.Notification, error) {
	n := &model.Notification{Channels: map[string]model.ChannelResult{}}

	err := s.pool.QueryRow(ctx, `
		SELECT id, overall_status, recipient, message, mode, requested_channels, created_at, updated_at
		FROM notifications WHERE id = $1
	`, id).Scan(
		&n.ID, &n.OverallStatus, &n.To, &n.Message, &n.Mode, &n.RequestedChannels, &n.CreatedAt, &n.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("select notification: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT channel, status, vendor, attempts
		FROM channel_results WHERE notification_id = $1
		ORDER BY channel
	`, id)
	if err != nil {
		return nil, fmt.Errorf("select channel_results: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			channel string
			status  string
			vendor  *string
			raw     []byte
		)
		if err := rows.Scan(&channel, &status, &vendor, &raw); err != nil {
			return nil, fmt.Errorf("scan channel_result: %w", err)
		}
		cr := model.ChannelResult{Status: status, Attempts: []model.Attempt{}}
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
