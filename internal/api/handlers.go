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

	"github.com/Pratanu123/notification-engine/internal/dispatch"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/store"
	"github.com/Pratanu123/notification-engine/internal/vendors/registry"
)

type Handler struct {
	store       *store.Store
	engine      *dispatch.Engine
	registry    *registry.Registry
	defaultMode string
	logger      *slog.Logger
}

func NewHandler(st *store.Store, engine *dispatch.Engine, reg *registry.Registry, defaultMode string, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		store:       st,
		engine:      engine,
		registry:    reg,
		defaultMode: defaultMode,
		logger:      logger,
	}
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /notify", h.CreateNotify)
	mux.HandleFunc("GET /notify/{id}", h.GetNotify)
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

	now := time.Now().UTC()
	n := &model.Notification{
		ID:                uuid.NewString(),
		OverallStatus:     model.StatusPending,
		To:                req.To,
		Message:           req.Message,
		Mode:              mode,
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

	// Dispatch asynchronously so the API returns quickly; clients poll GET /notify/{id}.
	go h.runDispatch(n.ID, channels, mode, req.To, req.Message)

	writeJSON(w, http.StatusAccepted, model.NotifyResponse{
		ID:            n.ID,
		OverallStatus: model.StatusPending,
	})
}

func (h *Handler) runDispatch(id string, channels []string, mode, to, message string) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	results, overall := h.engine.Dispatch(ctx, channels, mode, to, message)
	if err := h.store.SaveResults(ctx, id, overall, results); err != nil {
		h.logger.Error("save results", "id", id, "err", err)
	}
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

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
