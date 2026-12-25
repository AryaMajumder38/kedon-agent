// Command api serves the order intake API, the inbox webhook, owner decisions,
// Company Manager directives, and the live fleet console at http://localhost:8080.
package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	tlog "go.temporal.io/sdk/log"

	"github.com/AryaMajumder38/sutr-os/internal/agent"
	"github.com/AryaMajumder38/sutr-os/internal/api"
	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/codec"
	"github.com/AryaMajumder38/sutr-os/internal/config"
	"github.com/AryaMajumder38/sutr-os/internal/harness"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/llm"
	"github.com/AryaMajumder38/sutr-os/internal/manager"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
)

func main() {
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := ledger.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	// Optional Sider link (change hints + rate counters). nil when
	// SUTR_SIDER_ADDR is unset or misconfigured: every handler then runs its
	// pre-Sider Postgres path unchanged. Deferred here, so it closes after
	// apiServer.Close and the HTTP server shutdown below (defers are LIFO)
	// and flushes the hints queued until then.
	bus := openSider(cfg, "api")
	if bus != nil {
		defer bus.Close()
	}

	dc, err := codec.DataConverter(cfg.EncryptionKey)
	if err != nil {
		log.Fatal(err)
	}

	c, err := dialTemporal(cfg, dc)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	var runner *agent.Runner
	if cfg.LLMAPIKey != "" {
		runner = &agent.Runner{
			BaseURL:         cfg.LLMBaseURL,
			APIKey:          cfg.LLMAPIKey,
			Model:           cfg.LLMModel,
			MaxSteps:        4,
			MaxTokens:       768,
			MaxToolsPerStep: 4,
			HTTP: &http.Client{
				Timeout: 20 * time.Second,
				Transport: &http.Transport{
					MaxIdleConns:        64,
					MaxIdleConnsPerHost: 32,
					IdleConnTimeout:     90 * time.Second,
				},
			},
		}
		if cfg.LLMProvider == "anthropic" {
			c := llm.NewAnthropicClient(cfg.LLMAPIKey, runner.HTTP)
			runner.Reasoner = &agent.AnthropicTurnReasoner{Client: &c, Model: cfg.LLMModel, Effort: llm.ParseEffort(cfg.LLMEffort)}
		}
	}

	h := harness.NewEngine(store, runner)
	mgr := manager.New(store, h, &manager.TemporalDispatcher{Client: c, TaskQueue: cfg.TaskQueue}, runner)

	apiServer := api.NewServer(api.Options{
		Store:                 store,
		Temporal:              c,
		TaskQueue:             cfg.TaskQueue,
		Harness:               h,
		Manager:               mgr,
		APIKey:                cfg.APIKey,
		AuthTokens:            api.ParseAuthTokens(cfg.AuthTokens),
		RequireAuth:           cfg.RequireAuth,
		AllowUnsignedWebhooks: cfg.AllowUnsignedWebhooks,
		WebhookSecret:         cfg.WebhookSecret,
		// nil Bus => old polling handlers and no rate limits. Rate limits
		// need the Bus (shared counters) and fail open when Sider is down.
		Bus:             bus,
		RateLLMPerMin:   cfg.RateLLMPerMin,
		RateInboxPerMin: cfg.RateInboxPerMin,
	})
	// The API's own commits invalidate this process's live views and read
	// cache synchronously (read-your-writes) before the hint goes to Sider.
	// Without a bus Store.Changes stays a nil interface.
	store.Changes = storeSink(bus, apiServer.WrapChangeSink)

	// apiServer.Close ends the shared SSE feeds and hub subscriptions.
	// http.Server.Shutdown does not cancel request contexts, so the server
	// registers it as a shutdown hook: open streams return as soon as
	// Shutdown starts, instead of holding it until its deadline. Stream
	// requests that arrive after that have their connection dropped without
	// a response (http.ErrAbortHandler), so EventSource reconnects. The deferred call is an idempotent no-op on
	// that path and runs before bus.Close; the listener-error exit below
	// closes explicitly because os.Exit skips defers.
	defer apiServer.Close()
	srv := newHTTPServer(cfg.HTTPAddr, apiServer.Routes(), func() { _ = apiServer.Close() })

	errCh := make(chan error, 1)
	go func() {
		listenURL := "http://" + cfg.HTTPAddr
		if strings.HasPrefix(cfg.HTTPAddr, ":") {
			listenURL = "http://localhost" + cfg.HTTPAddr
		}
		slog.Info("sutr api + console",
			"url", listenURL,
			"task_queue", cfg.TaskQueue,
			"api_auth", cfg.AuthEnabled(),
			"webhook_hmac", cfg.WebhookSecret != "",
			"payload_encryption", cfg.EncryptionKey != "",
		)
		if !cfg.AuthEnabled() && !config.IsLoopbackAddr(cfg.HTTPAddr) && os.Getenv("SUTR_CONTAINER") == "" {
			slog.Warn("INSECURE: API is reachable beyond localhost with authentication DISABLED; any client on this network can act as the factory owner. "+
				"Set SUTR_API_KEY or SUTR_AUTH_TOKENS, or bind HTTP_ADDR=127.0.0.1:8080.", "http_addr", cfg.HTTPAddr)
		}
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			slog.Error("http server failed", "err", err)
			_ = apiServer.Close()
			if bus != nil {
				_ = bus.Close() // flush queued hints; os.Exit skips defers
			}
			store.Close()
			os.Exit(1)
		}
	case <-ctx.Done():
		slog.Info("shutting down api gracefully")
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			slog.Error("graceful shutdown failed", "err", err)
		}
	}
}

// newHTTPServer builds the API's HTTP server. onShutdown runs, in its own
// goroutine, as soon as Shutdown is called, so long-lived streams it ends do
// not keep Shutdown waiting for its deadline.
func newHTTPServer(addr string, h http.Handler, onShutdown func()) *http.Server {
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      70 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	if onShutdown != nil {
		srv.RegisterOnShutdown(onShutdown)
	}
	return srv
}

// storeSink returns the value for Store.Changes. Without a bus it is a nil
// interface, never a typed nil, so the store's nil check skips publishing.
// wrap, when set, may layer in-process invalidation over the bus; a nil
// result from it falls back to the bus alone.
func storeSink(bus *sider.Bus, wrap func(changes.Sink) changes.Sink) changes.Sink {
	if bus == nil {
		return nil
	}
	if wrap != nil {
		if s := wrap(bus); s != nil {
			return s
		}
	}
	return bus
}

// openSider builds the optional Sider bus. It never connects synchronously
// and never stops startup: on a config error (e.g. a non-loopback address
// without a token) it logs one line, without the token, and returns nil.
func openSider(cfg config.Config, process string) *sider.Bus {
	if !cfg.SiderEnabled() {
		return nil
	}
	bus, err := sider.New(sider.Options{
		Addr:    cfg.SiderAddr,
		Token:   cfg.SiderToken,
		TLS:     cfg.SiderTLS,
		Timeout: time.Duration(cfg.SiderTimeoutMS) * time.Millisecond,
		Process: process,
	})
	if err != nil || bus == nil {
		slog.Error("sider disabled: continuing on Postgres alone", "addr", cfg.SiderAddr, "err", err)
		return nil
	}
	slog.Info("sider live views enabled", "addr", cfg.SiderAddr, "tls", cfg.SiderTLS, "token_set", cfg.SiderToken != "",
		"timeout_ms", cfg.SiderTimeoutMS, "rate_llm_per_min", cfg.RateLLMPerMin, "rate_inbox_per_min", cfg.RateInboxPerMin)
	// Probe reachability in the background. The bus logs the result itself
	// (one line per state change, without the token), so nothing is logged
	// here: a second warning would report the same state twice.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = bus.Ping(ctx)
	}()
	return bus
}

func dialTemporal(cfg config.Config, dc converter.DataConverter) (client.Client, error) {
	opts := client.Options{
		HostPort:      cfg.TemporalAddress,
		Namespace:     cfg.Namespace,
		DataConverter: dc,
		Logger:        tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))),
	}
	var err error
	for range 20 {
		var c client.Client
		if c, err = client.Dial(opts); err == nil {
			return c, nil
		}
		time.Sleep(time.Second)
	}
	return nil, err
}
