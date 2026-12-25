// Command worker runs the Sutr agent fleet across two isolated Temporal task
// queues:
//   - sutr-fleet (core): deterministic workflows, Postgres ledger & bank payouts
//   - sutr-llm   (llm):  rate-limited LLM extraction & bounded agent loops
//
// Pollers autoscale dynamically via Temporal SDK v1.53 PollerBehaviorAutoscaling,
// and WorkerStopTimeout exceeds the longest activity timeout for zero-drop deploys.
package main

import (
	"context"
	"github.com/anthropics/anthropic-sdk-go/v2"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"

	"github.com/AryaMajumder38/sutr-os/internal/activities"
	"github.com/AryaMajumder38/sutr-os/internal/agent"
	"github.com/AryaMajumder38/sutr-os/internal/bank"
	"github.com/AryaMajumder38/sutr-os/internal/codec"
	"github.com/AryaMajumder38/sutr-os/internal/config"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/llm"
	"github.com/AryaMajumder38/sutr-os/internal/schedule"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
	"github.com/AryaMajumder38/sutr-os/internal/tools"
	"github.com/AryaMajumder38/sutr-os/internal/workflow"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	store, err := ledger.Open(context.Background(), cfg.DatabaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	// Optional Sider link: post-commit change hints from activities wake the
	// API's live views. nil when SUTR_SIDER_ADDR is unset or misconfigured;
	// the worker then behaves exactly as without Sider.
	if bus := openSider(cfg, "worker"); bus != nil {
		store.Changes = bus
		defer bus.Close()
	}

	dc, err := codec.DataConverter(cfg.EncryptionKey)
	if err != nil {
		log.Fatal(err)
	}
	if cfg.EncryptionKey != "" {
		slog.Info("temporal client-side AES-256-GCM payload encryption enabled")
	}

	c, err := dialTemporal(cfg, dc)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	var extractor llm.Extractor = llm.RuleExtractor{}
	var agentRunner *agent.Runner
	var turnReasoner agent.TurnReasoner = agent.OfflineReasoner{}
	if cfg.LLMAPIKey != "" {
		httpClient := &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     90 * time.Second,
			},
		}
		var primary llm.Extractor = &llm.OpenAICompatible{BaseURL: cfg.LLMBaseURL, APIKey: cfg.LLMAPIKey, Model: cfg.LLMModel, HTTP: httpClient}
		var claude *anthropic.Client
		if cfg.LLMProvider == "anthropic" {
			c := llm.NewAnthropicClient(cfg.LLMAPIKey, httpClient)
			claude = &c
			// Extraction is short, structured work: low effort is cheapest and fastest.
			extractEffort := llm.ParseEffort(cfg.LLMEffort)
			if extractEffort == "" {
				extractEffort = anthropic.OutputConfigEffortLow
			}
			primary = &llm.AnthropicExtractor{Client: claude, Model: cfg.LLMModel, Effort: extractEffort}
		}
		extractor = llm.Chain{
			Primary:            primary,
			Fallback:           llm.RuleExtractor{},
			PropagateTransient: true, // let Temporal retry transient 429/5xx before final-attempt fallback
		}
		agentRunner = &agent.Runner{
			BaseURL:         cfg.LLMBaseURL,
			APIKey:          cfg.LLMAPIKey,
			Model:           cfg.LLMModel,
			MaxSteps:        5,
			MaxTokens:       2048,
			MaxToolsPerStep: 4,
			HTTP:            httpClient,
			OnStep: func(ctx context.Context, step int) {
				defer func() { _ = recover() }()
				activity.RecordHeartbeat(ctx, step)
			},
		}
		turnReasoner = &agent.OpenAITurnReasoner{
			BaseURL: cfg.LLMBaseURL,
			APIKey:  cfg.LLMAPIKey,
			Model:   cfg.LLMModel,
			HTTP:    httpClient,
		}
		if claude != nil {
			claudeReasoner := &agent.AnthropicTurnReasoner{Client: claude, Model: cfg.LLMModel, Effort: llm.ParseEffort(cfg.LLMEffort)}
			turnReasoner = claudeReasoner
			agentRunner.Reasoner = claudeReasoner
		}
		slog.Info("Autonomous LLM agents + bounded loops enabled", "provider", cfg.LLMProvider, "model", cfg.LLMModel, "llm_queue", cfg.TaskQueueLLM)
	} else {
		slog.Info("LLM offline mode: Hinglish rules + offline multi-turn agent reasoner (set SUTR_LLM_API_KEY for live probabilistic LLM agents)")
	}

	launcher := &workflow.TemporalLauncher{Client: c, TaskQueue: cfg.TaskQueue}
	acts := &activities.Activities{
		Store:     store,
		Bank:      &bank.MockGateway{Pool: store.Pool},
		Extractor: extractor,
		Agents:    &agent.FactoryAgents{Store: store, Runner: agentRunner},
		Reasoner:  turnReasoner,
		ToolExec:  tools.NewExecutor(store, launcher),
		Chaos:     &activities.Chaos{CrashAfterTransfer: cfg.ChaosCrash},
	}
	if cfg.ChaosCrash {
		slog.Warn("💥 CHAOS MODE: this worker will kill itself right after its first bank transfer")
	}

	// 1. Core Worker (fast deterministic workflows, Postgres ledger, bank payouts).
	coreWorker := worker.New(c, cfg.TaskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize:     cfg.WorkerMaxActivity,
		MaxConcurrentWorkflowTaskExecutionSize: cfg.WorkerMaxWorkflow,
		WorkflowTaskPollerBehavior:             worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{InitialNumberOfPollers: 4, MinimumNumberOfPollers: 2, MaximumNumberOfPollers: 32}),
		ActivityTaskPollerBehavior:             worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{InitialNumberOfPollers: 4, MinimumNumberOfPollers: 2, MaximumNumberOfPollers: 32}),
		WorkerStopTimeout:                      55 * time.Second,
	})
	coreWorker.RegisterWorkflow(workflow.OrderWorkflow)
	coreWorker.RegisterWorkflow(workflow.LotWorkflow)
	coreWorker.RegisterWorkflow(workflow.PaymentWorkflow)
	coreWorker.RegisterWorkflow(workflow.DispatchWorkflow)
	coreWorker.RegisterWorkflow(workflow.PurchaseWorkflow)
	coreWorker.RegisterWorkflow(workflow.InboxWorkflow)
	coreWorker.RegisterWorkflow(workflow.FactorySupervisorWorkflow)
	coreWorker.RegisterWorkflow(workflow.SupervisorTriggerWorkflow)
	coreWorker.RegisterWorkflow(workflow.AutonomousAgentWorkflow)
	coreWorker.RegisterActivity(acts)

	// 2. Dedicated LLM Worker (isolated rate-limited queue so slow LLM calls never starve payouts).
	llmWorker := worker.New(c, cfg.TaskQueueLLM, worker.Options{
		DisableWorkflowWorker:              true,
		MaxConcurrentActivityExecutionSize: max(8, cfg.WorkerMaxActivity/4),
		TaskQueueActivitiesPerSecond:       cfg.LLMRateLimit,
		ActivityTaskPollerBehavior:         worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{InitialNumberOfPollers: 2, MinimumNumberOfPollers: 1, MaximumNumberOfPollers: 16}),
		WorkerStopTimeout:                  95 * time.Second,
	})
	llmWorker.RegisterActivity(acts)

	if cfg.BootstrapSchedules {
		if tenants, err := store.ListTenants(context.Background()); err == nil {
			for _, t := range tenants {
				demoTenant := t.Policy.DaySeconds > 0 && t.Policy.DaySeconds < 3600
				demoMode := demoTenant && cfg.DemoSchedules
				if demoTenant && !demoMode {
					slog.Info("demo tenant: proactive loops use daily cron (live LLM key set; SUTR_DEMO_SCHEDULES=true for 45-90s demo intervals)", "tenant", t.ID)
				}
				if err := schedule.EnsureFactoryAutonomousLoops(context.Background(), c, cfg.TaskQueue, t.ID, demoMode); err != nil {
					slog.Warn("schedule bootstrap failed", "tenant", t.ID, "err", err)
				}
			}
		}
	}

	if err := coreWorker.Start(); err != nil {
		log.Fatal(err)
	}
	if err := llmWorker.Start(); err != nil {
		coreWorker.Stop()
		log.Fatal(err)
	}

	slog.Info("sutr fleet workers started",
		"core_queue", cfg.TaskQueue,
		"llm_queue", cfg.TaskQueueLLM,
		"llm_rps", cfg.LLMRateLimit,
		"temporal", cfg.TemporalAddress,
		"gomaxprocs", runtime.GOMAXPROCS(0),
		"max_activities", cfg.WorkerMaxActivity,
		"max_workflows", cfg.WorkerMaxWorkflow,
		"poller_autoscaling", true,
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	slog.Info("draining core and llm workers gracefully")
	llmWorker.Stop()
	coreWorker.Stop()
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
	slog.Info("sider change hints enabled", "addr", cfg.SiderAddr, "tls", cfg.SiderTLS, "token_set", cfg.SiderToken != "", "timeout_ms", cfg.SiderTimeoutMS)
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
