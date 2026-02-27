package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"fizz-server/internal/auth"
	"fizz-server/internal/config"
	"fizz-server/internal/handler"
	"fizz-server/internal/httputil"
	"fizz-server/internal/hub"
	"fizz-server/internal/metrics"
	"fizz-server/internal/ratelimit"
	"fizz-server/internal/store"

	"github.com/dgraph-io/badger/v4"
	"github.com/go-chi/chi/v5"
	"golang.org/x/time/rate"
)

func main() {
	// Configure structured logger from environment.
	var level slog.LevelVar
	if s := os.Getenv("FIZZ_LOG_LEVEL"); s != "" {
		if err := level.UnmarshalText([]byte(s)); err != nil {
			fmt.Fprintf(os.Stderr, "invalid FIZZ_LOG_LEVEL %q: %v\n", s, err)
			os.Exit(1)
		}
	}
	var logHandler slog.Handler
	opts := &slog.HandlerOptions{Level: &level}
	if os.Getenv("FIZZ_LOG_FORMAT") == "json" {
		logHandler = slog.NewJSONHandler(os.Stderr, opts)
	} else {
		logHandler = slog.NewTextHandler(os.Stderr, opts)
	}
	logger := slog.New(logHandler)
	slog.SetDefault(logger)

	cfg, err := config.Load(logger.With("component", "config"))
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}
	auth.SetPepper(cfg.PepperSecret)

	const (
		blockCacheSize = 256 << 20
		indexCacheSize = 128 << 20
	)

	badgerOpts := badger.DefaultOptions(cfg.DBPath).
		WithLogger(&badgerLogger{logger: logger.With("component", "badger")}).
		WithBlockCacheSize(blockCacheSize). // ZSTD is enabled by default so Block Cache is useful
		WithIndexCacheSize(indexCacheSize). // 128 MB — cache SST indexes + bloom filters in RAM
		WithCompactL0OnClose(true)          // compact L0 on shutdown → faster reads on next start
	db, err := badger.Open(badgerOpts)
	if err != nil {
		logger.Error("failed to open badger", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	verifyPepperSentinel(db, logger)
	// Note: RunValueLogGC is not called. Badger v4's default ValueThreshold is
	// 1 MB; all records stored here (User ≈ 45 B, Group ≤ ~2 KB) fall well
	// below that limit and are written inline in the LSM — nothing ever lands
	// in the value log, so GC would be a permanent no-op. TTL-based expiry
	// (default 7 days) keeps the dataset self-bounding via LSM compaction.
	var touchWG sync.WaitGroup
	touchCtx, cancelTouchCtx := context.WithCancel(context.Background())
	defer func() {
		cancelTouchCtx()
		done := make(chan struct{})
		go func() { touchWG.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second): //nolint:mnd
			logger.Warn("touch goroutines did not finish in time, continuing")
		}
	}()

	var connWG sync.WaitGroup

	s := store.New(db, store.Config{
		GroupTTL:      cfg.GroupTTL,
		UserTTL:       cfg.UserTTL,
		MaxGroupSize:  cfg.MaxGroupSize,
		TouchInterval: cfg.TouchInterval,
	}, logger.With("component", "store"))
	s.StartTouchSweep(touchCtx)
	h := hub.New(logger.With("component", "hub"))

	authHandler := handler.NewAuthHandler(s, logger.With("component", "auth"))
	groupHandler := handler.NewGroupHandler(s, h, logger.With("component", "group"))
	connLimit := hub.NewIPConnLimit(cfg.MaxConnsPerIP)
	userLimit := hub.NewUserConnLimit()
	m := metrics.RegisterMetrics(h)

	// Rate limiters (configurable via env vars).
	// Config values (e.g. RegisterRate) are expressed as events per minute
	// (see FIZZ_*_RATE_PER_MIN env vars); rate.Limit expects events per
	// second, hence the /60.0 conversion on each.
	registerRL := ratelimit.NewTokenBucket(rate.Limit(cfg.RegisterRate/60.0), cfg.RegisterBurst, cfg.TrustedIPHeader)
	groupRL := ratelimit.NewTokenBucket(rate.Limit(cfg.GroupRate/60.0), cfg.GroupBurst, cfg.TrustedIPHeader)
	validateRL := ratelimit.NewTokenBucket(rate.Limit(cfg.ValidateRate/60.0), cfg.ValidateBurst, cfg.TrustedIPHeader)
	wsUpgradeRL := ratelimit.NewTokenBucket(rate.Limit(cfg.WSUpgradeRate/60.0), cfg.WSUpgradeBurst, cfg.TrustedIPHeader)
	wsAuthRL := ratelimit.NewTokenBucket(rate.Limit(cfg.WSAuthRate/60.0), cfg.WSAuthBurst, cfg.TrustedIPHeader)
	defer registerRL.Stop()
	defer groupRL.Stop()
	defer validateRL.Stop()
	defer wsUpgradeRL.Stop()
	defer wsAuthRL.Stop()

	wsHandler := handler.NewWSHandler(handler.WSConfig{
		Store:           s,
		Hub:             h,
		ConnLimit:       connLimit,
		UserLimit:       userLimit,
		WSRateLimit:     cfg.WSRateLimit,
		AuthRL:          wsAuthRL,
		TrustedIPHeader: cfg.TrustedIPHeader,
		TouchWG:         &touchWG,
		TouchCtx:        touchCtx,
		ConnWG:          &connWG,
		Logger:          logger.With("component", "ws"),
	})

	r := chi.NewRouter()
	r.Use(m.Middleware())
	r.Use(httputil.NoCacheMiddleware)

	// Public: registration with its own rate limit.
	r.With(registerRL.Middleware).Post("/auth/register", authHandler.Register)

	// WebSocket: unauthenticated upgrade; auth happens via first message.
	r.With(wsUpgradeRL.Middleware).Get("/ws", wsHandler.Upgrade)

	authMW := auth.Middleware(s, &touchWG, touchCtx, logger.With("component", "auth"))

	// Validate: rate limit runs before auth DB lookup to prevent DoS.
	r.With(validateRL.Middleware, authMW).Get("/auth/validate", authHandler.Validate)

	// Authenticated routes: rate limit runs before auth DB lookup to prevent DoS.
	r.Group(func(r chi.Router) {
		r.With(groupRL.Middleware, authMW).Post("/groups", groupHandler.Create)
		r.With(groupRL.Middleware, authMW).Post("/groups/{id}/join", groupHandler.Join)
		r.With(groupRL.Middleware, authMW).Delete("/groups/leave", groupHandler.Leave)
	})

	const (
		headerTimeout  = 10 * time.Second
		readTimeout    = 30 * time.Second
		writeTimeout   = 30 * time.Second
		idleTimeout    = 120 * time.Second
		maxHeaderBytes = 8 << 10 // 8 KiB
	)

	// Debug/metrics server (localhost only).
	debugMux := http.NewServeMux()
	debugMux.Handle("/metrics", m.Handler())
	debugSrv := &http.Server{
		Addr:              cfg.DebugAddr,
		Handler:           debugMux,
		ReadHeaderTimeout: headerTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           r,
		ReadHeaderTimeout: headerTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}

	// Graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	startErr := make(chan error, 2)

	go func() {
		logger.Info("debug server listening", "addr", cfg.DebugAddr)
		if err := debugSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			startErr <- fmt.Errorf("debug listen error: %w", err)
		}
	}()
	go func() {
		logger.Info("fizz-server listening", "addr", cfg.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			startErr <- fmt.Errorf("listen error: %w", err)
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-startErr:
		logger.Error("fatal listen error", "error", err)
		stop()
	}

	// Drain any second listen error so it isn't silently lost.
	select {
	case err := <-startErr:
		logger.Error("fatal listen error", "error", err)
	default:
	}

	logger.Info("shutting down...")

	// Close all WebSocket connections first so hijacked sockets don't
	// prevent srv.Shutdown from draining.
	h.CloseAll()

	debugCtx, debugCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer debugCancel()
	if err := debugSrv.Shutdown(debugCtx); err != nil {
		logger.Error("debug shutdown error", "error", err)
	}

	httpCtx, httpCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer httpCancel()
	if err := srv.Shutdown(httpCtx); err != nil {
		logger.Error("http shutdown error", "error", err)
	}

	// Wait for live WebSocket connection goroutines to exit.
	// srv.Shutdown stops new upgrades; hub.CloseAll closes existing
	// connections, causing readPump (and thus the connWG goroutine) to
	// return promptly. The timeout is a safety net.
	connDone := make(chan struct{})
	go func() { connWG.Wait(); close(connDone) }()
	select {
	case <-connDone:
	case <-time.After(handler.WSAuthTimeout + time.Second):
		logger.Warn("ws connections did not finish in time, continuing")
	}

	logger.Info("goodbye")
}

// verifyPepperSentinel checks that the FIZZ_PEPPER_SECRET has not changed
// since the database was created. If the pepper changes, all existing token
// hashes become unreachable and every user silently becomes "not found".
func verifyPepperSentinel(db *badger.DB, logger *slog.Logger) {
	sentinelKey := []byte("meta:pepper")
	// "fizz-pepper-sentinel" is a fixed, well-known canary input (not a real
	// token). If the pepper changes, HashToken produces a different output
	// for this input and the mismatch is detected. The string is arbitrary
	// but must never change across releases, or it would false-positive.
	currentHash := []byte(auth.HashToken("fizz-pepper-sentinel"))

	err := db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(sentinelKey)
		if err != nil {
			return err
		}
		return item.Value(func(stored []byte) error {
			if string(stored) != string(currentHash) {
				return errors.New("FIZZ_PEPPER_SECRET has changed since the database was created. " +
					"All existing token hashes are unreachable. Restore the original " +
					"pepper or delete the database to start fresh.")
			}
			return nil
		})
	})
	if err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
		logger.Error("pepper sentinel check failed", "error", err)
		os.Exit(1)
	}
	if errors.Is(err, badger.ErrKeyNotFound) {
		// First startup: write the sentinel.
		if err := db.Update(func(txn *badger.Txn) error {
			return txn.Set(sentinelKey, currentHash)
		}); err != nil {
			logger.Error("failed to write pepper sentinel", "error", err)
			os.Exit(1)
		}
		return
	}
}

// badgerLogger adapts slog to Badger's Logger interface.
// Debugf is intentionally suppressed to avoid noisy output.
type badgerLogger struct {
	logger *slog.Logger
}

func (l *badgerLogger) Errorf(f string, v ...any) {
	l.logger.Error(fmt.Sprintf(f, v...))
}

func (l *badgerLogger) Warningf(f string, v ...any) {
	l.logger.Warn(fmt.Sprintf(f, v...))
}

func (l *badgerLogger) Infof(f string, v ...any) {
	l.logger.Info(fmt.Sprintf(f, v...))
}

func (l *badgerLogger) Debugf(string, ...any) {} // suppressed
