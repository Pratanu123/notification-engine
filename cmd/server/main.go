package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/Pratanu123/notification-engine/internal/api"
	"github.com/Pratanu123/notification-engine/internal/breaker"
	"github.com/Pratanu123/notification-engine/internal/config"
	"github.com/Pratanu123/notification-engine/internal/dispatch"
	"github.com/Pratanu123/notification-engine/internal/metrics"
	"github.com/Pratanu123/notification-engine/internal/queue"
	"github.com/Pratanu123/notification-engine/internal/service"
	"github.com/Pratanu123/notification-engine/internal/store"
	"github.com/Pratanu123/notification-engine/internal/vendors/registry"
)

func main() {
	_ = godotenv.Load()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()

	ctx := context.Background()
	st, err := store.New(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("database", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	if err := st.Migrate(ctx, "migrations"); err != nil {
		logger.Error("migrate", "err", err)
		os.Exit(1)
	}

	breakers := breaker.NewRegistry(breaker.Config{
		FailureThreshold: cfg.BreakerFailureThreshold,
		Cooldown:         cfg.BreakerCooldown,
	}, func(name string, state breaker.State) {
		metrics.BreakerState.WithLabelValues(name).Set(float64(state))
		logger.Info("breaker state change", "vendor", name, "state", state.String())
	})

	reg := registry.New(cfg)
	// Warm breakers for known vendors so /internal/breakers and metrics are populated.
	for _, ch := range reg.SupportedChannels() {
		vs, _ := reg.VendorsFor(ch)
		for _, v := range vs {
			b := breakers.Get(v.Name())
			metrics.BreakerState.WithLabelValues(v.Name()).Set(float64(b.State()))
		}
	}

	engine := dispatch.NewEngine(reg, breakers)

	retryQueue, err := queue.NewRetryQueue(queue.Config{
		RedisAddr:    cfg.RedisAddr,
		RedisDB:      cfg.RedisDB,
		Workers:      cfg.RetryWorkers,
		MaxRetries:   cfg.RetryMaxAttempts,
		BaseDelay:    cfg.RetryBaseDelay,
		MaxDelay:     cfg.RetryMaxDelay,
		PollInterval: cfg.RetryPollInterval,
	}, logger)
	if err != nil {
		logger.Error("redis", "err", err)
		os.Exit(1)
	}
	defer retryQueue.Close()

	notifier := service.NewNotifier(st, engine, retryQueue, cfg.RetryMaxAttempts, logger)
	workers := queue.NewWorkerPool(retryQueue, notifier.HandleRetry, logger)
	workers.Start()

	handler := api.NewHandler(st, notifier, reg, breakers, retryQueue, cfg.DispatchMode, logger)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	workers.Stop()
}
