// Package api is the HTTP edge: order intake, the WhatsApp-style inbox webhook,
// owner one-tap decisions (via synchronous Temporal Updates), Company Manager
// directives, and the live Mission-Control console.
package api

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/AryaMajumder38/sutr-os/internal/activities"
	"github.com/AryaMajumder38/sutr-os/internal/changes"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
	"github.com/AryaMajumder38/sutr-os/internal/harness"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/manager"
	"github.com/AryaMajumder38/sutr-os/internal/policy"
	"github.com/AryaMajumder38/sutr-os/internal/sider"
	"github.com/AryaMajumder38/sutr-os/internal/tools"
	"github.com/AryaMajumder38/sutr-os/internal/workflow"
)

//go:embed console.html agents.html live.html
var consoleFS embed.FS

const maxRequestBodyBytes = 1 << 20 // 1 MiB DoS cap on all POST payloads

// AuthPrincipal binds a Bearer token to a specific tenant (or "*" wildcard) and
// server-enforced RBAC role so callers cannot spoof sender_role or cross tenants.
type AuthPrincipal struct {
	TenantID string
	Role     string
}

type authCtxKey struct{}

// ParseAuthTokens parses SUTR_AUTH_TOKENS ("tok1:tenantUUID:owner,tok2:*:manager").
func ParseAuthTokens(raw string) map[string]AuthPrincipal {
	out := map[string]AuthPrincipal{}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.Split(entry, ":")
		if len(parts) != 3 {
			continue
		}
		tok, tid, role := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), strings.ToLower(strings.TrimSpace(parts[2]))
		if tok != "" && tid != "" && role != "" {
			out[tok] = AuthPrincipal{TenantID: tid, Role: role}
		}
	}
	return out
}

// Options configures a Server eagerly (zero unsynchronized lazy-init races).
type Options struct {
	Store                 *ledger.Store
	Temporal              client.Client
	TaskQueue             string
	Harness               *harness.Engine
	Manager               *manager.Manager
	APIKey                string                   // optional legacy wildcard Bearer key
	AuthTokens            map[string]AuthPrincipal // optional tenant+role scoped Bearer tokens
	RequireAuth           bool                     // fail closed on /v1/ if no valid Bearer token
	AllowUnsignedWebhooks bool                     // explicit opt-in when auth is enabled without WebhookSecret
	WebhookSecret         string                   // optional: enforces X-Hub-Signature-256 on POST /inbox

	// Bus is the optional Sider link (nil = Sider off: every handler runs its
	// pre-Sider code path). When set, live streams share one builder per
	// tenant woken by change hints, /live-snapshot and /dashboard use a
	// gen-checked read cache while the tenant's hints are live (old handler
	// otherwise), and the rate limits below are enforced. cmd/api must set
	// Store.Changes = WrapChangeSink(bus) for read-your-writes.
	Bus             *sider.Bus
	RateLLMPerMin   int // POST /ask, /manage, /agents/run, /agents/manager/goal per tenant; 0 = off
	RateInboxPerMin int // POST /inbox per tenant, verified (HMAC or Bearer) callers only; 0 = off
}

// Server wires HTTP to the ledger, Temporal, Harness Engine, and Company Manager.
type Server struct {
	Store                 *ledger.Store
	Temporal              client.Client
	TaskQueue             string
	Harness               *harness.Engine
	Manager               *manager.Manager
	APIKey                string
	AuthTokens            map[string]AuthPrincipal
	RequireAuth           bool
	AllowUnsignedWebhooks bool
	WebhookSecret         string
	Bus                   *sider.Bus
	RateLLMPerMin         int
	RateInboxPerMin       int

	live    *liveState // nil unless Bus is set
	limiter limiter    // nil unless Bus is set
}

// NewServer constructs a fully initialized, race-free HTTP Server.
func NewServer(opts Options) *Server {
	tq := opts.TaskQueue
	if tq == "" {
		tq = workflow.TaskQueue
	}
	h := opts.Harness
	if h == nil {
		h = harness.NewEngine(opts.Store, nil)
	}
	mgr := opts.Manager
	if mgr == nil {
		var disp manager.Dispatcher
		if opts.Temporal != nil {
			disp = &manager.TemporalDispatcher{Client: opts.Temporal, TaskQueue: tq}
		}
		mgr = manager.New(opts.Store, h, disp, nil)
	}
	s := &Server{
		Store:                 opts.Store,
		Temporal:              opts.Temporal,
		TaskQueue:             tq,
		Harness:               h,
		Manager:               mgr,
		APIKey:                opts.APIKey,
		AuthTokens:            opts.AuthTokens,
		RequireAuth:           opts.RequireAuth,
		AllowUnsignedWebhooks: opts.AllowUnsignedWebhooks,
		WebhookSecret:         opts.WebhookSecret,
		Bus:                   opts.Bus,
		RateLLMPerMin:         opts.RateLLMPerMin,
		RateInboxPerMin:       opts.RateInboxPerMin,
	}
	if opts.Bus != nil {
		s.live = newLiveState(s, newBusSource(opts.Bus))
		s.limiter = opts.Bus
	}
	return s
}

// Close stops the live feeds and change subscriptions (Sider path). Open SSE
// streams return. It does not close Store, Temporal or Bus. Nil-safe and
// idempotent.
func (s *Server) Close() error {
	if s == nil || s.live == nil {
		return nil
	}
	s.live.close()
	return nil
}

// WrapChangeSink returns the sink cmd/api sets as Store.Changes. With Sider
// off (no live state) it returns next unchanged. Otherwise the returned sink
// first applies each committed change locally and synchronously: when the
// tenant's signal exists it bumps its gen and wakes the matching feeds, like
// a received hint (it never creates a signal or subscription). Then it calls
// next (may be nil), normally the Sider bus. So a GET right after the API's
// own committed write never gets a pre-write cache entry, whatever the hint
// latency or loss.
func (s *Server) WrapChangeSink(next changes.Sink) changes.Sink {
	if s == nil || s.live == nil {
		return next
	}
	h := s.live.hub
	return changes.SinkFunc(func(ctx context.Context, c changes.Change) {
		h.localChanged(c)
		if next != nil {
			next.Changed(ctx, c)
		}
	})
}

func (s *Server) taskQueue() string {
	if s.TaskQueue != "" {
		return s.TaskQueue
	}
	return workflow.TaskQueue
}

// Routes returns the HTTP handler with body limits, optional auth/HMAC, and request logging.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		b, _ := consoleFS.ReadFile("console.html")
		setHTMLSecurityHeaders(w)
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /agents", func(w http.ResponseWriter, r *http.Request) {
		b, _ := consoleFS.ReadFile("agents.html")
		setHTMLSecurityHeaders(w)
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, r *http.Request) {
		b, _ := consoleFS.ReadFile("live.html")
		setHTMLSecurityHeaders(w)
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"ok": "true"}) })
	mux.HandleFunc("GET /v1/tenants/{tenant}/live-snapshot", s.auth(s.getLiveSnapshot))
	mux.HandleFunc("GET /v1/tenants/{tenant}/live-stream", s.auth(s.streamLiveOrchestration))
	mux.HandleFunc("GET /v1/tenants/{tenant}/dashboard", s.auth(s.dashboard))
	mux.HandleFunc("GET /v1/tenants/{tenant}/stock", s.auth(s.listStock))
	mux.HandleFunc("POST /v1/tenants/{tenant}/stock/{sku}/restock", s.auth(s.restock))
	mux.HandleFunc("GET /v1/tenants/{tenant}/memories", s.auth(s.listMemories))
	mux.HandleFunc("POST /v1/tenants/{tenant}/supervisor/trigger", s.auth(s.triggerSupervisor))
	mux.HandleFunc("POST /v1/tenants/{tenant}/ask", s.auth(s.rateLimited(rateGroupLLM, s.ask)))
	mux.HandleFunc("POST /v1/tenants/{tenant}/manage", s.auth(s.rateLimited(rateGroupLLM, s.manage)))
	mux.HandleFunc("POST /v1/tenants/{tenant}/agents/run", s.auth(s.rateLimited(rateGroupLLM, s.runAgent)))
	mux.HandleFunc("POST /v1/tenants/{tenant}/agents/manager/goal", s.auth(s.rateLimited(rateGroupLLM, s.sendPersistentManagerGoal)))
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-specs", s.auth(s.agentSpecs))
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-stream", s.auth(s.streamFleetSessions))
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-sessions", s.auth(s.listAgentSessions))
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-sessions/{id}", s.auth(s.getAgentSession))
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-sessions/{id}/events", s.auth(s.getAgentSessionEvents))
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-sessions/{id}/stream", s.auth(s.streamAgentSessionEvents))
	mux.HandleFunc("GET /v1/tenants/{tenant}/tool-executions", s.auth(s.listToolExecutions))
	mux.HandleFunc("GET /v1/tenants/{tenant}/context", s.auth(s.listContext))
	mux.HandleFunc("GET /v1/tenants/{tenant}/agent-messages", s.auth(s.listAgentMessages))
	mux.HandleFunc("GET /v1/tenants/{tenant}/purchase-orders", s.auth(s.listPurchaseOrders))
	mux.HandleFunc("GET /v1/tenants/{tenant}/harness/runs", s.auth(s.listHarnessRuns))
	mux.HandleFunc("POST /v1/tenants/{tenant}/orders", s.auth(s.createOrder))
	mux.HandleFunc("GET /v1/tenants/{tenant}/orders/{order}", s.auth(s.getOrder))
	mux.HandleFunc("POST /v1/tenants/{tenant}/orders/{order}/cancel", s.auth(s.cancelOrder))
	mux.HandleFunc("POST /v1/tenants/{tenant}/inbox", s.inbox)
	mux.HandleFunc("GET /v1/tenants/{tenant}/escalations", s.auth(s.listEscalations))
	mux.HandleFunc("POST /v1/tenants/{tenant}/escalations/{id}/resolve", s.auth(s.resolve))
	return logRequests(mux)
}

func (s *Server) authEnabled() bool {
	return s.RequireAuth || s.APIKey != "" || len(s.AuthTokens) > 0
}

func (s *Server) matchToken(got string) (AuthPrincipal, bool) {
	if got == "" {
		return AuthPrincipal{}, false
	}
	for tok, p := range s.AuthTokens {
		if subtle.ConstantTimeCompare([]byte(got), []byte(tok)) == 1 {
			return p, true
		}
	}
	if s.APIKey != "" && subtle.ConstantTimeCompare([]byte(got), []byte(s.APIKey)) == 1 {
		return AuthPrincipal{TenantID: "*", Role: ""}, true
	}
	return AuthPrincipal{}, false
}

// resolveRole returns the server-bound role when authenticated with a scoped
// token (ignoring any client-supplied sender_role so callers cannot escalate
// privileges), falling back to bodyRole only when no token role is bound.
func resolveRole(r *http.Request, bodyRole string) string {
	if p, ok := r.Context().Value(authCtxKey{}).(AuthPrincipal); ok && p.Role != "" {
		return p.Role
	}
	return strings.ToLower(strings.TrimSpace(bodyRole))
}

// requireStaff enforces owner/manager privileges on mutating operational routes.
func (s *Server) requireStaff(w http.ResponseWriter, r *http.Request, bodyRole string) bool {
	if p, ok := r.Context().Value(authCtxKey{}).(AuthPrincipal); ok && p.Role != "" {
		if p.Role != "owner" && p.Role != "manager" {
			writeErr(w, 403, fmt.Sprintf("role %q is not authorized for this operation", p.Role))
			return false
		}
		return true
	}
	role := strings.ToLower(strings.TrimSpace(bodyRole))
	if role == "" {
		role = strings.ToLower(strings.TrimSpace(r.Header.Get("X-Sutr-Role")))
	}
	if role != "" && role != "owner" && role != "manager" {
		writeErr(w, 403, fmt.Sprintf("role %q is not authorized for this operation", role))
		return false
	}
	return true
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant := r.PathValue("tenant")
		if s.Store != nil && tenant != "" && !isValidUUID(tenant) {
			writeErr(w, 400, "invalid tenant id (expected UUID)")
			return
		}
		if s.authEnabled() {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if got == r.Header.Get("Authorization") {
				got = ""
			}
			p, ok := s.matchToken(got)
			if !ok {
				writeErr(w, 401, "unauthorized")
				return
			}
			if p.TenantID != "*" && tenant != "" && !strings.EqualFold(p.TenantID, tenant) {
				writeErr(w, 403, "cross-tenant access denied")
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), authCtxKey{}, p))
		}
		next(w, r)
	}
}

func decodeLimited(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	return json.NewDecoder(r.Body).Decode(dst)
}

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	if s.live != nil && s.dashboardCached(w, r) {
		return
	}
	d, err := s.Store.Dashboard(r.Context(), r.PathValue("tenant"))
	if errors.Is(err, ledger.ErrNotFound) {
		s.live.oldPathFailed(r.PathValue("tenant"))
		writeErr(w, 404, "unknown tenant")
		return
	}
	if err != nil {
		s.live.oldPathFailed(r.PathValue("tenant"))
		slog.Error("dashboard failed", "err", err)
		writeErr(w, 500, "failed to load dashboard")
		return
	}
	writeJSON(w, 200, d)
}

type createOrderReq struct {
	BuyerName       string  `json:"buyer_name"`
	BuyerPhone      string  `json:"buyer_phone"`
	ItemName        string  `json:"item_name"`
	FabricSKU       string  `json:"fabric_sku"`
	Quantity        int     `json:"quantity"`
	UnitPriceRupees float64 `json:"unit_price_rupees"`
	DueInDays       int     `json:"due_in_days"`
	IdempotencyKey  string  `json:"idempotency_key"`
	SenderRole      string  `json:"sender_role"`
}

func (s *Server) createOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var req createOrderReq
	if err := decodeLimited(w, r, &req); err != nil {
		writeErr(w, 400, "invalid JSON payload")
		return
	}
	if !s.requireStaff(w, r, req.SenderRole) {
		return
	}
	if req.BuyerName == "" || req.ItemName == "" || req.Quantity <= 0 || req.Quantity > 100_000 ||
		req.UnitPriceRupees <= 0 || req.UnitPriceRupees > 1_000_000 || req.DueInDays <= 0 || req.DueInDays > 365 {
		writeErr(w, 400, "buyer_name, item_name, bounded quantity (1..100000), unit_price_rupees (1..1000000), and due_in_days (1..365) are required")
		return
	}
	idemKey := req.IdempotencyKey
	if idemKey == "" {
		idemKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	t, err := s.Store.GetTenant(ctx, r.PathValue("tenant"))
	if err != nil {
		writeErr(w, 404, "unknown tenant")
		return
	}
	// DDQ Finding #11: reject unknown fabric_sku upfront before starting OrderWorkflow.
	sku := strings.TrimSpace(req.FabricSKU)
	if sku == "" {
		sku = "cambric-ivory"
	}
	if stock, serr := s.Store.ListStock(ctx, t.ID); serr == nil && len(stock) > 0 {
		found := false
		for _, item := range stock {
			if item.SKU == sku {
				found = true
				break
			}
		}
		if !found {
			writeErr(w, 400, fmt.Sprintf("unknown fabric_sku %q for this factory", sku))
			return
		}
	}
	due := time.Now().Add(t.Policy.Days(req.DueInDays))
	unitPaise := int64(math.Round(req.UnitPriceRupees * 100))
	o, err := s.Store.CreateOrder(ctx, ledger.NewOrder{
		TenantID: t.ID, BuyerName: req.BuyerName, BuyerPhone: req.BuyerPhone,
		ItemName: req.ItemName, FabricSKU: req.FabricSKU, Quantity: req.Quantity,
		UnitPricePaise: unitPaise, DueDate: due, IdempotencyKey: idemKey,
	})
	if err != nil {
		slog.Error("create order failed", "err", err)
		writeErr(w, 500, "failed to create order")
		return
	}
	in := domain.OrderInput{
		TenantID: t.ID, OrderID: o.ID, OrderCode: o.Code, BuyerName: o.BuyerName, BuyerPhone: o.BuyerPhone,
		ItemName: o.ItemName, FabricSKU: o.FabricSKU, Quantity: o.Quantity, UnitPricePaise: o.UnitPricePaise,
		DueDate: o.DueDate, Policy: t.Policy,
	}
	_, err = s.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    o.WorkflowID,
		TaskQueue:             s.taskQueue(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Priority:              temporal.Priority{PriorityKey: 3, FairnessKey: t.ID},
	}, workflow.OrderWorkflow, in)
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if err != nil && !errors.As(err, &already) {
		slog.Error("start order workflow failed", "order", o.Code, "err", err)
		writeErr(w, 502, "order agent temporarily unavailable; retry with same Idempotency-Key")
		return
	}
	writeJSON(w, 201, o)
}

func (s *Server) cancelOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var req struct {
		Reason     string `json:"reason"`
		SenderRole string `json:"sender_role"`
	}
	_ = decodeLimited(w, r, &req)
	if !s.requireStaff(w, r, req.SenderRole) {
		return
	}
	o, err := s.Store.GetOrder(ctx, r.PathValue("tenant"), r.PathValue("order"))
	if err != nil {
		writeErr(w, 404, "unknown order")
		return
	}
	if o.Status == domain.OrderDelivered || o.Status == domain.OrderCancelled || o.Status == domain.OrderRejected {
		writeErr(w, 409, fmt.Sprintf("order %s is already %s", o.Code, o.Status))
		return
	}
	if req.Reason == "" {
		req.Reason = "cancelled by owner"
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Temporal.SignalWorkflow(sctx, o.WorkflowID, "", workflow.SignalCancelOrder, req.Reason); err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			writeErr(w, 409, fmt.Sprintf("order %s workflow already completed", o.Code))
			return
		}
		slog.Error("cancel signal failed", "order", o.Code, "err", err)
		writeErr(w, 502, "order agent unreachable")
		return
	}
	writeJSON(w, 202, map[string]string{"status": "cancelling", "order_code": o.Code})
}

func (s *Server) manage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prompt     string `json:"prompt"`
		SenderRole string `json:"sender_role"`
		Legacy     bool   `json:"legacy"`
	}
	if err := decodeLimited(w, r, &req); err != nil || strings.TrimSpace(req.Prompt) == "" {
		writeErr(w, 400, "prompt is required")
		return
	}
	role := resolveRole(r, req.SenderRole)
	// Agent-First default: route directives directly to durable AutonomousAgentWorkflow
	// (CompanyManagerAgent) on Temporal so the LLM decides tools & delegations dynamically.
	if s.Temporal != nil && !req.Legacy {
		s.dispatchAutonomousAgent(w, r, r.PathValue("tenant"), domain.AgentSupervisor, req.Prompt, role, 55)
		return
	}
	resp, err := s.Manager.Direct(r.Context(), manager.DirectiveRequest{
		TenantID:   r.PathValue("tenant"),
		SenderRole: role,
		Prompt:     req.Prompt,
	})
	if errors.Is(err, harness.ErrForbidden) {
		writeErr(w, 403, err.Error())
		return
	}
	if err != nil {
		slog.Error("manager directive failed", "err", err)
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, resp)
}

// sendPersistentManagerGoal sends a synchronous validated UpdateAgentGoal to
// the factory's always-on persistent CompanyManagerAgent entity (surviving across
// days/months via rolling memory compaction + ContinueAsNew).
func (s *Server) sendPersistentManagerGoal(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Goal       string `json:"goal"`
		SenderRole string `json:"sender_role"`
	}
	if err := decodeLimited(w, r, &req); err != nil || strings.TrimSpace(req.Goal) == "" {
		writeErr(w, 400, "goal is required")
		return
	}
	role := resolveRole(r, req.SenderRole)
	if role != "owner" && role != "manager" {
		writeErr(w, 403, fmt.Sprintf("role %q cannot direct persistent manager agent", role))
		return
	}
	if s.Temporal == nil {
		writeErr(w, 503, "temporal client unavailable")
		return
	}
	tenant := r.PathValue("tenant")
	wfID := workflow.ManagerAgentWorkflowID(tenant)
	ev := workflow.AgentGoalEvent{
		Goal:       req.Goal,
		SenderRole: role,
		TaintLevel: policy.TaintTrusted,
		ThreadID:   wfID,
	}
	// Ensure persistent entity exists, then send validated UpdateAgentGoal.
	_, _ = s.Temporal.ExecuteWorkflow(r.Context(), client.StartWorkflowOptions{
		ID:                    wfID,
		TaskQueue:             s.taskQueue(),
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		Priority:              temporal.Priority{PriorityKey: 2, FairnessKey: tenant},
	}, workflow.AutonomousAgentWorkflow, workflow.AgentMissionInput{
		TenantID:       tenant,
		AgentName:      domain.AgentSupervisor,
		SenderRole:     "system",
		ThreadID:       wfID,
		TaintLevel:     policy.TaintTrusted,
		Persistent:     true,
		MaxGoalsPerRun: 25,
	})
	uh, err := s.Temporal.UpdateWorkflow(r.Context(), client.UpdateWorkflowOptions{
		WorkflowID:   wfID,
		UpdateName:   workflow.UpdateAgentGoal,
		Args:         []any{ev},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		if serr := s.Temporal.SignalWorkflow(r.Context(), wfID, "", workflow.SignalAgentGoal, ev); serr != nil {
			writeErr(w, 502, "persistent manager agent unreachable")
			return
		}
		writeJSON(w, 202, map[string]any{"workflow_id": wfID, "status": "queued_via_signal"})
		return
	}
	var ack string
	if err := uh.Get(r.Context(), &ack); err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 202, map[string]any{"workflow_id": wfID, "status": ack})
}

func (s *Server) runAgent(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Agent       string `json:"agent"`
		AgentName   string `json:"agent_name"`
		Goal        string `json:"goal"`
		SenderRole  string `json:"sender_role"`
		WaitSeconds int    `json:"wait_seconds"`
	}
	if err := decodeLimited(w, r, &req); err != nil || strings.TrimSpace(req.Goal) == "" {
		writeErr(w, 400, "goal is required")
		return
	}
	agentName := strings.ToLower(strings.TrimSpace(req.Agent))
	if agentName == "" {
		agentName = strings.ToLower(strings.TrimSpace(req.AgentName))
	}
	if agentName == "" {
		agentName = domain.AgentSupervisor
	}
	if _, ok := tools.GetSpec(agentName); !ok {
		writeErr(w, 400, "unknown agent persona (allowed: manager, ops, procurement, comms, finance)")
		return
	}
	s.dispatchAutonomousAgent(w, r, r.PathValue("tenant"), agentName, req.Goal, resolveRole(r, req.SenderRole), req.WaitSeconds)
}

func (s *Server) dispatchAutonomousAgent(w http.ResponseWriter, r *http.Request, tenant, agentName, goal, senderRole string, waitSeconds int) {
	role := strings.ToLower(strings.TrimSpace(senderRole))
	if role != "owner" && role != "manager" {
		if s.Store != nil {
			_ = s.Store.RecordHarnessRun(r.Context(), ledger.HarnessRun{
				TenantID: tenant, HarnessName: "autonomous_" + agentName, Intent: "AUTONOMOUS_AGENT",
				SenderRole: role, Prompt: goal, Answer: "RBAC_DENIED",
				BlockedTools: []string{"rbac_denied"}, Source: "rbac-guard", Verified: false,
			})
		}
		writeErr(w, 403, fmt.Sprintf("role %q is not authorized to launch autonomous agent %q", role, agentName))
		return
	}
	if s.Temporal == nil {
		writeErr(w, 503, "temporal client unavailable")
		return
	}

	// DDQ Finding #7: use cryptographic randomness instead of UnixNano so
	// concurrent /agents/run calls never collide on coarser OS clocks (e.g. Windows).
	wfID := fmt.Sprintf("agent:%s:%s:%s", tenant, agentName, newRandomID())
	run, err := s.Temporal.ExecuteWorkflow(r.Context(), client.StartWorkflowOptions{
		ID:        wfID,
		TaskQueue: s.taskQueue(),
		Priority:  temporal.Priority{PriorityKey: 2, FairnessKey: tenant},
	}, workflow.AutonomousAgentWorkflow, workflow.AgentMissionInput{
		TenantID:   tenant,
		AgentName:  agentName,
		Goal:       goal,
		SenderRole: role,
		ThreadID:   wfID,
		TaintLevel: policy.TaintTrusted,
	})
	if err != nil {
		slog.Error("start autonomous agent failed", "agent", agentName, "err", err)
		writeErr(w, 502, "failed to launch autonomous agent")
		return
	}

	if waitSeconds <= 0 {
		waitSeconds = 55
	}
	if waitSeconds > 60 {
		waitSeconds = 60
	}
	waitCtx, cancel := context.WithTimeout(r.Context(), time.Duration(waitSeconds)*time.Second)
	defer cancel()
	var res workflow.AgentMissionResult
	if err := run.Get(waitCtx, &res); err != nil {
		if errors.Is(waitCtx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
			writeJSON(w, 202, map[string]any{
				"workflow_id": wfID,
				"agent_name":  agentName,
				"status":      "RUNNING_OR_WAITING_HITL",
			})
			return
		}
		slog.Error("autonomous agent mission failed", "wf", wfID, "err", err)
		writeErr(w, 500, "autonomous agent mission failed")
		return
	}
	writeJSON(w, 200, res)
}

func (s *Server) listAgentSessions(w http.ResponseWriter, r *http.Request) {
	list, err := s.Store.ListAgentSessions(r.Context(), r.PathValue("tenant"), 25)
	if err != nil {
		slog.Error("list agent sessions failed", "err", err)
		writeErr(w, 500, "failed to load agent sessions")
		return
	}
	writeJSON(w, 200, list)
}

func (s *Server) getAgentSession(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	tenant, id := r.PathValue("tenant"), r.PathValue("id")
	sess, err := s.Store.GetAgentSession(ctx, tenant, id)
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown agent session")
		return
	}
	if err != nil {
		slog.Error("get agent session failed", "err", err)
		writeErr(w, 500, "failed to load agent session")
		return
	}
	turns, _ := s.Store.LoadAgentTurnsForContext(ctx, tenant, id, 40, 40)
	execs, _ := s.Store.ListToolExecutions(ctx, tenant, id, 40)
	resp := map[string]any{
		"session":         sess,
		"turns":           turns,
		"tool_executions": execs,
	}
	if s.Temporal != nil {
		if v, err := s.Temporal.QueryWorkflow(ctx, id, "", workflow.QueryState); err == nil {
			var live workflow.AgentLiveState
			if v.Get(&live) == nil {
				resp["live"] = live
			}
		}
	}
	writeJSON(w, 200, resp)
}

func (s *Server) listToolExecutions(w http.ResponseWriter, r *http.Request) {
	list, err := s.Store.ListToolExecutions(r.Context(), r.PathValue("tenant"), r.URL.Query().Get("workflow_id"), 40)
	if err != nil {
		slog.Error("list tool executions failed", "err", err)
		writeErr(w, 500, "failed to load tool executions")
		return
	}
	writeJSON(w, 200, list)
}

func (s *Server) listContext(w http.ResponseWriter, r *http.Request) {
	entries, err := s.Store.ReadSharedContext(r.Context(), r.PathValue("tenant"), nil, 30)
	if err != nil {
		slog.Error("read shared context failed", "err", err)
		writeErr(w, 500, "failed to load shared context")
		return
	}
	writeJSON(w, 200, entries)
}

func (s *Server) listAgentMessages(w http.ResponseWriter, r *http.Request) {
	msgs, err := s.Store.ListAgentMessages(r.Context(), r.PathValue("tenant"), r.URL.Query().Get("thread_id"), 40)
	if err != nil {
		slog.Error("list agent messages failed", "err", err)
		writeErr(w, 500, "failed to load agent messages")
		return
	}
	writeJSON(w, 200, msgs)
}

func (s *Server) listPurchaseOrders(w http.ResponseWriter, r *http.Request) {
	pos, err := s.Store.ListPurchaseOrders(r.Context(), r.PathValue("tenant"), 20)
	if err != nil {
		slog.Error("list purchase orders failed", "err", err)
		writeErr(w, 500, "failed to load purchase orders")
		return
	}
	writeJSON(w, 200, pos)
}

func (s *Server) ask(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prompt     string `json:"prompt"`
		SenderRole string `json:"sender_role"`
	}
	if err := decodeLimited(w, r, &req); err != nil || strings.TrimSpace(req.Prompt) == "" {
		writeErr(w, 400, "prompt is required")
		return
	}
	resp, err := s.Harness.Ask(r.Context(), harness.AskRequest{
		TenantID:   r.PathValue("tenant"),
		SenderRole: resolveRole(r, req.SenderRole),
		Prompt:     req.Prompt,
	})
	if errors.Is(err, harness.ErrForbidden) {
		writeErr(w, 403, err.Error())
		return
	}
	if err != nil {
		slog.Error("harness ask failed", "err", err)
		writeErr(w, 500, "failed to process query")
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) listHarnessRuns(w http.ResponseWriter, r *http.Request) {
	runs, err := s.Store.ListHarnessRuns(r.Context(), r.PathValue("tenant"), 20)
	if err != nil {
		slog.Error("list harness runs failed", "err", err)
		writeErr(w, 500, "failed to load harness runs")
		return
	}
	writeJSON(w, 200, runs)
}

func (s *Server) listMemories(w http.ResponseWriter, r *http.Request) {
	mems, err := s.Store.RecallMemories(r.Context(), r.PathValue("tenant"),
		r.URL.Query().Get("entity_type"), r.URL.Query().Get("entity_id"), 30)
	if err != nil {
		slog.Error("list memories failed", "err", err)
		writeErr(w, 500, "failed to load memories")
		return
	}
	writeJSON(w, 200, mems)
}

func (s *Server) triggerSupervisor(w http.ResponseWriter, r *http.Request) {
	tenant := r.PathValue("tenant")
	var req struct {
		Kind       string `json:"kind"`
		SenderRole string `json:"sender_role"`
	}
	if err := decodeLimited(w, r, &req); err != nil {
		writeErr(w, 400, "invalid JSON payload")
		return
	}
	if !s.requireStaff(w, r, req.SenderRole) {
		return
	}
	if !slices.Contains([]string{"standup", "stock_audit", "quality_audit", "invoice_chase"}, req.Kind) {
		writeErr(w, 400, "kind must be standup, stock_audit, quality_audit, or invoice_chase")
		return
	}
	ev := workflow.SupervisorEvent{
		Kind: req.Kind,
		Key:  fmt.Sprintf("manual:%s:%d", req.Kind, time.Now().UnixNano()),
	}
	sctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	_, err := s.Temporal.SignalWithStartWorkflow(sctx,
		workflow.SupervisorWorkflowID(tenant),
		workflow.SignalSupervisorEvent, ev,
		client.StartWorkflowOptions{
			ID:                    workflow.SupervisorWorkflowID(tenant),
			TaskQueue:             s.taskQueue(),
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
			Priority:              temporal.Priority{PriorityKey: 5, FairnessKey: tenant},
		},
		workflow.FactorySupervisorWorkflow,
		workflow.SupervisorState{TenantID: tenant},
	)
	if err != nil {
		slog.Error("supervisor signal failed", "err", err)
		writeErr(w, 502, "supervisor unreachable")
		return
	}
	writeJSON(w, 202, map[string]string{"status": "triggered", "kind": req.Kind})
}

func (s *Server) listStock(w http.ResponseWriter, r *http.Request) {
	items, err := s.Store.ListStock(r.Context(), r.PathValue("tenant"))
	if err != nil {
		slog.Error("list stock failed", "err", err)
		writeErr(w, 500, "failed to load stock")
		return
	}
	writeJSON(w, 200, items)
}

func (s *Server) restock(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Meters     float64 `json:"meters"`
		Key        string  `json:"idempotency_key"`
		SenderRole string  `json:"sender_role"`
	}
	if err := decodeLimited(w, r, &req); err != nil || req.Meters <= 0 || req.Meters > 1e6 {
		writeErr(w, 400, "meters > 0 required")
		return
	}
	if !s.requireStaff(w, r, req.SenderRole) {
		return
	}
	if req.Key == "" {
		req.Key = fmt.Sprintf("manual-restock:%s:%d", r.PathValue("sku"), time.Now().UnixNano())
	}
	avail, err := s.Store.RestockFabric(r.Context(), ledger.StockIntent{
		TenantID: r.PathValue("tenant"), SKU: r.PathValue("sku"), Meters: req.Meters, IdempotencyKey: req.Key,
	})
	if err != nil {
		slog.Error("restock failed", "err", err)
		writeErr(w, 500, "restock failed")
		return
	}
	writeJSON(w, 200, map[string]any{"sku": r.PathValue("sku"), "available_meters": avail})
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	o, err := s.Store.GetOrder(ctx, r.PathValue("tenant"), r.PathValue("order"))
	if err != nil {
		writeErr(w, 404, "unknown order")
		return
	}
	resp := map[string]any{"order": o}
	if v, err := s.Temporal.QueryWorkflow(ctx, o.WorkflowID, "", workflow.QueryState); err == nil {
		var st workflow.OrderState
		if v.Get(&st) == nil {
			resp["live"] = st
		}
	}
	writeJSON(w, 200, resp)
}

type inboxReq struct {
	ExternalID string `json:"external_id"`
	Sender     string `json:"sender"`
	Text       string `json:"text"`
}

// inbox is the WhatsApp webhook. Starts InboxWorkflow TEMPORAL-FIRST with
// WorkflowID = inbox:<tenant>:<external_id> (SaveInbox runs inside the first
// activity), eliminating the dual-write permanent-message-loss bug on retries.
func (s *Server) inbox(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	tenant := r.PathValue("tenant")
	if s.Store != nil && tenant != "" && !isValidUUID(tenant) {
		writeErr(w, 400, "invalid tenant id (expected UUID)")
		return
	}

	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	if err != nil {
		writeErr(w, 413, "request payload too large")
		return
	}
	// verified: the caller passed the HMAC or the Bearer check below.
	verified := false
	if s.WebhookSecret != "" {
		if !verifyHMAC256(rawBody, r.Header.Get("X-Hub-Signature-256"), s.WebhookSecret) {
			writeErr(w, 401, "invalid webhook signature")
			return
		}
		verified = true
	} else if s.authEnabled() && !s.AllowUnsignedWebhooks {
		// DDQ Finding #6: when API auth is enabled without a webhook secret, do not
		// leave /inbox open to anonymous callers — require a valid Bearer token.
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if got == r.Header.Get("Authorization") {
			got = ""
		}
		p, ok := s.matchToken(got)
		if !ok {
			writeErr(w, 401, "webhook signature or Bearer token required")
			return
		}
		if p.TenantID != "*" && tenant != "" && !strings.EqualFold(p.TenantID, tenant) {
			writeErr(w, 403, "cross-tenant access denied")
			return
		}
		verified = true
	}
	// Rate limit only verified callers (HMAC or Bearer above). With unsigned
	// webhooks allowed, or auth off and no secret, nobody is verified and the
	// limit is skipped: otherwise an anonymous flood could use up the
	// tenant's quota and get its real webhook traffic refused.
	if verified && !s.allowRate(w, r, rateGroupInbox) {
		return
	}

	var req inboxReq
	if err := json.Unmarshal(rawBody, &req); err != nil || strings.TrimSpace(req.Text) == "" {
		writeErr(w, 400, "text is required")
		return
	}
	if req.Sender == "" {
		req.Sender = "unknown"
	}
	if req.ExternalID == "" {
		// Deterministic fallback hash over (sender|text|minute) instead of UnixNano so rapid retries dedupe.
		h := sha1.Sum([]byte(fmt.Sprintf("%s|%s|%d", req.Sender, strings.TrimSpace(req.Text), time.Now().Unix()/60)))
		req.ExternalID = "wa-" + hex.EncodeToString(h[:8])
	}

	// Temporal-first start: duplicate retries hit WorkflowExecutionAlreadyStarted cleanly.
	run, err := s.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                                       "inbox:" + tenant + ":" + req.ExternalID,
		TaskQueue:                                s.taskQueue(),
		WorkflowIDConflictPolicy:                 enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
		Priority:                                 temporal.Priority{PriorityKey: 3, FairnessKey: tenant},
	}, workflow.InboxWorkflow, activities.ExtractInput{
		TenantID: tenant, ExternalID: req.ExternalID, Sender: req.Sender, Text: req.Text,
	})
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &already) {
		writeJSON(w, 200, map[string]any{"external_id": req.ExternalID, "duplicate": true})
		return
	}
	if err != nil {
		slog.Error("inbox workflow start failed", "external_id", req.ExternalID, "err", err)
		writeErr(w, 502, "inbox temporarily unavailable; safe to retry")
		return
	}
	writeJSON(w, 202, map[string]any{"external_id": req.ExternalID, "workflow_id": run.GetID()})
}

func (s *Server) listEscalations(w http.ResponseWriter, r *http.Request) {
	list, err := s.Store.ListEscalations(r.Context(), r.PathValue("tenant"), r.URL.Query().Get("all") == "")
	if err != nil {
		slog.Error("list escalations failed", "err", err)
		writeErr(w, 500, "failed to load escalations")
		return
	}
	writeJSON(w, 200, list)
}

type resolveReq struct {
	Decision   string            `json:"decision"`
	Note       string            `json:"note"`
	SenderRole string            `json:"sender_role"`
	Correction *domain.LotReturn `json:"correction,omitempty"`
}

// resolve is the owner's one tap. Uses a synchronous validated Temporal Update
// (UpdateOwnerDecision) so Temporal atomically accepts strictly ONE winner
// before Postgres marks RESOLVED (eliminating TOCTOU split-brain).
func (s *Server) resolve(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	tenant, id := r.PathValue("tenant"), r.PathValue("id")
	var req resolveReq
	if err := decodeLimited(w, r, &req); err != nil {
		writeErr(w, 400, "invalid JSON payload")
		return
	}
	if !s.requireStaff(w, r, req.SenderRole) {
		return
	}
	if req.Correction != nil && (req.Correction.ReturnedUnits < 0 || req.Correction.RejectedUnits < 0 || req.Correction.ReturnedUnits > 1e6 || req.Correction.RejectedUnits > 1e6) {
		writeErr(w, 400, "correction quantities must be non-negative and bounded")
		return
	}
	e, err := s.Store.GetEscalation(ctx, tenant, id)
	if err != nil {
		writeErr(w, 404, "unknown escalation")
		return
	}
	if e.Status != "OPEN" {
		writeErr(w, 409, "already resolved: "+e.Decision)
		return
	}
	if !slices.Contains(e.Options, req.Decision) {
		writeErr(w, 400, "decision must be one of "+strings.Join(e.Options, ", "))
		return
	}

	decisionPayload := domain.OwnerDecision{
		EscalationID: e.ID, Decision: req.Decision, Note: req.Note, Correction: req.Correction,
	}
	sctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	// Prefer synchronous validated Update; fall back to legacy Signal only if
	// an older workflow run predates UpdateOwnerDecision.
	uh, err := s.Temporal.UpdateWorkflow(sctx, client.UpdateWorkflowOptions{
		WorkflowID:   e.WorkflowID,
		UpdateName:   workflow.UpdateOwnerDecision,
		Args:         []any{decisionPayload},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err == nil {
		var accepted string
		if uerr := uh.Get(sctx, &accepted); uerr != nil {
			if strings.Contains(uerr.Error(), "already answered") || strings.Contains(uerr.Error(), "stale escalation") {
				writeErr(w, 409, uerr.Error())
				return
			}
			slog.Warn("update decision failed, falling back to signal", "workflow", e.WorkflowID, "err", uerr)
			if serr := s.Temporal.SignalWorkflow(sctx, e.WorkflowID, "", workflow.SignalOwnerDecision, decisionPayload); serr != nil {
				writeErr(w, 502, "agent unreachable")
				return
			}
		}
	} else {
		slog.Warn("update rpc unavailable, falling back to signal", "workflow", e.WorkflowID, "err", err)
		if serr := s.Temporal.SignalWorkflow(sctx, e.WorkflowID, "", workflow.SignalOwnerDecision, decisionPayload); serr != nil {
			writeErr(w, 502, "agent unreachable")
			return
		}
	}

	if err := s.Store.ResolveEscalation(ctx, tenant, id, req.Decision, req.Note); err != nil && !errors.Is(err, ledger.ErrAlreadyResolved) {
		slog.Error("resolve escalation DB update failed", "id", id, "err", err)
		writeErr(w, 500, "decision delivered but failed to record status")
		return
	}
	writeJSON(w, 200, map[string]string{"status": "resolved", "decision": req.Decision})
}

func verifyHMAC256(body []byte, sigHeader, secret string) bool {
	if !strings.HasPrefix(sigHeader, "sha256=") {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(sigHeader), []byte(expected))
}

func newRandomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func setHTMLSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src 'self' https://fonts.gstatic.com; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		h.ServeHTTP(w, r)
		if r.Method != http.MethodGet {
			slog.Info("http", "method", r.Method, "path", r.URL.Path, "took", time.Since(start).Round(time.Millisecond))
		}
	})
}
