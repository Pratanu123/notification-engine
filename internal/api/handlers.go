package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Pratanu123/notification-engine/internal/breaker"
	"github.com/Pratanu123/notification-engine/internal/metrics"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/store"
	"github.com/Pratanu123/notification-engine/internal/vendors"
)

// NotificationStore is the persistence surface used by handlers (Postgres or memory).
type NotificationStore interface {
	CreatePending(ctx context.Context, n *model.Notification) error
	Get(ctx context.Context, id string) (*model.Notification, error)
	GetByIdempotencyKey(ctx context.Context, key string) (*model.Notification, error)
	ListDLQ(ctx context.Context, limit int) ([]model.DLQEntry, error)
}

// NotifierService coordinates async dispatch and DLQ replay.
type NotifierService interface {
	RunInitialDispatch(ctx context.Context, id string, channels []string, mode, to, message string)
	ReplayDLQ(ctx context.Context, dlqID string) (*model.DLQEntry, error)
}

// VendorRegistry validates channels and lists known vendors.
type VendorRegistry interface {
	VendorsFor(channel string) ([]vendors.Vendor, error)
	SupportedChannels() []string
}

// RetryInspector reports whether a notification/channel is still queued.
type RetryInspector interface {
	ContainsNotification(ctx context.Context, notificationID, channel string) (bool, error)
}

type Handler struct {
	store       NotificationStore
	notifier    NotifierService
	registry    VendorRegistry
	breakers    *breaker.Registry
	retries     RetryInspector
	defaultMode string
	logger      *slog.Logger
}

func NewHandler(
	st NotificationStore,
	notifier NotifierService,
	reg VendorRegistry,
	breakers *breaker.Registry,
	retries RetryInspector,
	defaultMode string,
	logger *slog.Logger,
) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		store:       st,
		notifier:    notifier,
		registry:    reg,
		breakers:    breakers,
		retries:     retries,
		defaultMode: defaultMode,
		logger:      logger,
	}
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /notify", h.CreateNotify)
	mux.HandleFunc("GET /notify/{id}", h.GetNotify)
	mux.HandleFunc("GET /internal/breakers", h.ListBreakers)
	mux.HandleFunc("GET /dlq", h.ListDLQ)
	mux.HandleFunc("POST /dlq/{id}/replay", h.ReplayDLQ)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

func (h *Handler) CreateNotify(w http.ResponseWriter, r *http.Request) {
	var req model.NotifyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	channels := normalizeChannels(req.ResolvedChannels())
	if len(channels) == 0 {
		writeError(w, http.StatusBadRequest, `provide "channels" (list) or "channel" (singular)`)
		return
	}
	if strings.TrimSpace(req.To) == "" || strings.TrimSpace(req.Message) == "" {
		writeError(w, http.StatusBadRequest, `"to" and "message" are required`)
		return
	}

	for _, ch := range channels {
		if _, err := h.registry.VendorsFor(ch); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}

	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = h.defaultMode
	}
	if mode != model.ModeSequential && mode != model.ModeFanout {
		writeError(w, http.StatusBadRequest, `mode must be "sequential" or "fanout"`)
		return
	}

	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey != "" {
		existing, err := h.store.GetByIdempotencyKey(r.Context(), idemKey)
		if err == nil {
			writeJSON(w, http.StatusOK, model.NotifyResponse{
				ID:            existing.ID,
				OverallStatus: existing.OverallStatus,
			})
			return
		}
		if !errors.Is(err, store.ErrNotFound) {
			h.logger.Error("idempotency lookup", "err", err)
			writeError(w, http.StatusInternalServerError, "failed to check idempotency key")
			return
		}
	}

	priority := normalizePriority(req.Priority)
	for _, ch := range channels {
		metrics.NotifyRequests.WithLabelValues(ch, priority).Inc()
	}

	now := time.Now().UTC()
	n := &model.Notification{
		ID:                uuid.NewString(),
		OverallStatus:     model.StatusPending,
		To:                req.To,
		Message:           req.Message,
		Mode:              mode,
		IdempotencyKey:    idemKey,
		RequestedChannels: channels,
		Channels:          map[string]model.ChannelResult{},
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	if err := h.store.CreatePending(r.Context(), n); err != nil {
		h.logger.Error("create notification", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to persist notification")
		return
	}

	go h.notifier.RunInitialDispatch(context.Background(), n.ID, channels, mode, req.To, req.Message)

	writeJSON(w, http.StatusAccepted, model.NotifyResponse{
		ID:            n.ID,
		OverallStatus: model.StatusPending,
	})
}

func (h *Handler) GetNotify(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "missing id")
		return
	}

	n, err := h.store.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "notification not found")
		return
	}
	if err != nil {
		h.logger.Error("get notification", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to load notification")
		return
	}

	for ch, cr := range n.Channels {
		if cr.InRetryQueue && h.retries != nil {
			ok, err := h.retries.ContainsNotification(r.Context(), id, ch)
			if err == nil && !ok {
				cr.InRetryQueue = false
				n.Channels[ch] = cr
			}
		}
	}

	writeJSON(w, http.StatusOK, model.GetNotifyResponse{
		ID:            n.ID,
		OverallStatus: n.OverallStatus,
		To:            n.To,
		Message:       n.Message,
		Mode:          n.Mode,
		Channels:      n.Channels,
		CreatedAt:     n.CreatedAt,
		UpdatedAt:     n.UpdatedAt,
	})
}

func (h *Handler) ListBreakers(w http.ResponseWriter, r *http.Request) {
	for _, ch := range h.registry.SupportedChannels() {
		vs, _ := h.registry.VendorsFor(ch)
		for _, v := range vs {
			_ = h.breakers.Get(v.Name())
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"breakers": h.breakers.Snapshots()})
}

func (h *Handler) ListDLQ(w http.ResponseWriter, r *http.Request) {
	entries, err := h.store.ListDLQ(r.Context(), 100)
	if err != nil {
		h.logger.Error("list dlq", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to list DLQ")
		return
	}
	if entries == nil {
		entries = []model.DLQEntry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (h *Handler) ReplayDLQ(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "missing id")
		return
	}
	entry, err := h.notifier.ReplayDLQ(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "dlq entry not found")
		return
	}
	if err != nil {
		h.logger.Error("replay dlq", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to replay DLQ entry")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status": "requeued",
		"entry":  entry,
	})
}

func normalizeChannels(in []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(in))
	for _, c := range in {
		c = strings.ToLower(strings.TrimSpace(c))
		if c == "" {
			continue
		}
		if _, ok := seen[c]; ok {
			continue
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	return out
}

func normalizePriority(p string) string {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case "critical", "high", "normal", "low":
		return strings.ToLower(strings.TrimSpace(p))
	default:
		return "normal"
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
