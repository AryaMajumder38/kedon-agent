package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go.temporal.io/sdk/temporal"

	"github.com/AryaMajumder38/sutr-os/internal/agent"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/policy"
	"github.com/AryaMajumder38/sutr-os/internal/tools"
)

// LoadContextInput prepares a turn's fresh Postgres snapshot + masked history.
type LoadContextInput struct {
	TenantID         string `json:"tenant_id"`
	WorkflowID       string `json:"workflow_id"`
	AgentName        string `json:"agent_name"`
	Goal             string `json:"goal"`
	SenderRole       string `json:"sender_role"`
	ThreadID         string `json:"thread_id"`
	ParentWorkflowID string `json:"parent_workflow_id"`
	DelegationDepth  int    `json:"delegation_depth"`
	TaintLevel       string `json:"taint_level"`
	RollingSummary   string `json:"rolling_summary"`
	KeepFullTurns    int    `json:"keep_full_turns"`
}

// LoadedContext is returned to AutonomousAgentWorkflow with fresh DB facts
// and masked recent turns (keeping Temporal History tiny).
type LoadedContext struct {
	Policy        domain.Policy   `json:"policy"`
	ContextPrompt string          `json:"context_prompt"`
	Messages      []agent.Message `json:"messages"`
}

// LoadAgentContext upserts the session row, hydrates live Postgres state, and
// loads recent turns with automatic observation masking for older tool dumps.
func (a *Activities) LoadAgentContext(ctx context.Context, in LoadContextInput) (LoadedContext, error) {
	p := domain.DefaultPolicy()
	var sb strings.Builder

	fmt.Fprintf(&sb, "<mission_goal taint=%q sender_role=%q>\n%s\n</mission_goal>\n",
		in.TaintLevel, in.SenderRole, in.Goal)
	if in.RollingSummary != "" {
		fmt.Fprintf(&sb, "\n<prior_compacted_summary>\n%s\n</prior_compacted_summary>\n", in.RollingSummary)
	}

	var msgs []agent.Message
	if a.Store != nil && in.TenantID != "" {
		_ = a.Store.UpsertAgentSession(ctx, ledger.AgentSession{
			WorkflowID:       in.WorkflowID,
			TenantID:         in.TenantID,
			AgentName:        in.AgentName,
			Goal:             in.Goal,
			SenderRole:       in.SenderRole,
			ThreadID:         in.ThreadID,
			ParentWorkflowID: in.ParentWorkflowID,
			DelegationDepth:  in.DelegationDepth,
			TaintLevel:       in.TaintLevel,
			Status:           "RUNNING",
			RollingSummary:   in.RollingSummary,
		})
		if t, err := a.Store.GetTenant(ctx, in.TenantID); err == nil {
			p = t.Policy
			fmt.Fprintf(&sb, "\n<factory_policy name=%q default_supplier=\"Surat Textile Mills\" auto_pay_limit=%s auto_po_limit=%s max_rework_pct=%.1f/>\n",
				t.Name, domain.Rupees(p.AutoPayLimitPaise), domain.Rupees(p.EffectiveAutonomy().MaxAutoPOPaise), p.EffectiveAutonomy().MaxAutoReworkPct)
		}
		if snap, err := a.Store.FactorySnapshot(ctx, in.TenantID); err == nil {
			b, _ := json.Marshal(snap)
			fmt.Fprintf(&sb, "\n<live_factory_snapshot authoritative=\"true\">\n%s\n</live_factory_snapshot>\n", string(b))
		}
		if shared, err := a.Store.ReadSharedContext(ctx, in.TenantID, nil, 8); err == nil && len(shared) > 0 {
			// DDQ Finding #5: NEVER passively inject UNTRUSTED_EXTERNAL blackboard
			// entries into a TRUSTED session's context (prevents 2-hop taint laundering).
			var visible []ledger.ContextEntry
			for _, ent := range shared {
				if in.TaintLevel == policy.TaintTrusted && ent.TaintLevel == policy.TaintUntrustedExternal {
					continue
				}
				visible = append(visible, ent)
			}
			if len(visible) > 0 {
				b, _ := json.Marshal(visible)
				fmt.Fprintf(&sb, "\n<shared_context_blackboard>\n%s\n</shared_context_blackboard>\n", string(b))
			}
		}
		keepFull := in.KeepFullTurns
		if keepFull <= 0 {
			keepFull = 4
		}
		if turns, err := a.Store.LoadAgentTurnsForContext(ctx, in.TenantID, in.WorkflowID, 24, keepFull); err == nil {
			for _, t := range turns {
				m := agent.Message{
					Role:       t.Role,
					Content:    t.Content,
					ToolCallID: t.ToolCallID,
					ToolName:   t.ToolName,
				}
				if len(t.ToolCallsJSON) > 2 {
					_ = json.Unmarshal(t.ToolCallsJSON, &m.ToolCalls)
				}
				msgs = append(msgs, m)
			}
		}
	}

	return LoadedContext{
		Policy:        p,
		ContextPrompt: sb.String(),
		Messages:      msgs,
	}, nil
}

// ReasonOneTurnInput invokes strictly ONE LLM reasoning step on sutr-llm.
type ReasonOneTurnInput struct {
	TenantID      string          `json:"tenant_id"`
	WorkflowID    string          `json:"workflow_id"`
	AgentName     string          `json:"agent_name"`
	Goal          string          `json:"goal"`
	ContextPrompt string          `json:"context_prompt"`
	Messages      []agent.Message `json:"messages"`
	TurnNo        int             `json:"turn_no"`
	MaxTokens     int             `json:"max_tokens"`
}

// ReasonOneTurn executes ONE LLM call with heartbeating, HTTP 429 Retry-After
// propagation, non-retryable 4xx classification, and external turn logging.
func (a *Activities) ReasonOneTurn(ctx context.Context, in ReasonOneTurnInput) (agent.TurnResponse, error) {
	tryHeartbeat(ctx, fmt.Sprintf("agent:%s:turn:%d", in.AgentName, in.TurnNo))

	spec, ok := tools.GetSpec(in.AgentName)
	if !ok {
		return agent.TurnResponse{}, nonRetryable(fmt.Errorf("unknown agent persona %q", in.AgentName), "UnknownAgent")
	}

	// Enforce the daily token budget BEFORE spending tokens: the policy gate only
	// sees tool calls, so without this check LLM turns kept running past the cap.
	if over, used, budget := a.overTokenBudget(ctx, in.TenantID); over {
		return agent.TurnResponse{
			Content: fmt.Sprintf("Mission stopped before calling the LLM: daily token budget reached (%d/%d tokens). "+
				"Raise autonomy.daily_token_budget for this tenant or wait for the daily reset.", used, budget),
			Model:  "budget-guard",
			Source: "budget-guard",
		}, nil
	}

	reasoner := a.Reasoner
	if reasoner == nil {
		reasoner = agent.OfflineReasoner{}
	}

	req := agent.TurnRequest{
		AgentName:     in.AgentName,
		Goal:          in.Goal,
		SystemPrompt:  spec.SystemPrompt + tools.ToolBudgetPrinciple,
		ContextPrompt: in.ContextPrompt,
		Messages:      in.Messages,
		ToolDefs:      tools.ToolDefinitionsForAgent(in.AgentName),
		MaxTokens:     in.MaxTokens,
		TurnNo:        in.TurnNo,
	}

	resp, err := reasoner.ReasonOneTurn(ctx, req)
	if err != nil {
		var he *agent.HTTPError
		if errors.As(err, &he) {
			if !he.IsRetryable() {
				return agent.TurnResponse{}, nonRetryable(err, "LLMClientError")
			}
			if he.RetryAfter > 0 {
				return agent.TurnResponse{}, temporal.NewApplicationErrorWithOptions(
					err.Error(), "LLMRateLimit",
					temporal.ApplicationErrorOptions{NextRetryDelay: he.RetryAfter},
				)
			}
		}
		// Final-attempt degradation to offline reasoner if hosted LLM is completely down.
		if tryAttempt(ctx) >= 3 {
			resp, err = agent.OfflineReasoner{}.ReasonOneTurn(ctx, req)
			if err != nil {
				return agent.TurnResponse{}, err
			}
		} else {
			return agent.TurnResponse{}, err
		}
	}

	if a.Store != nil && in.TenantID != "" {
		tcRaw, _ := json.Marshal(resp.ToolCalls)
		_ = a.Store.AppendAgentTurn(ctx, ledger.AgentTurn{
			TenantID:      in.TenantID,
			WorkflowID:    in.WorkflowID,
			TurnNo:        in.TurnNo,
			Role:          "assistant",
			Content:       resp.Content,
			ToolCallsJSON: tcRaw,
			Tokens:        resp.Usage.TotalTokens,
		})
		_, _ = a.Store.RecordDailyUsage(ctx, in.TenantID, resp.Usage.TotalTokens, 1, 0, 0)
	}
	return resp, nil
}

// EvaluateToolPolicy runs the deterministic Policy Decision Point with live DB checks.
func (a *Activities) EvaluateToolPolicy(ctx context.Context, in tools.EvalInput) (policy.Verdict, error) {
	exec := a.ToolExec
	if exec == nil {
		exec = tools.NewExecutor(a.Store, nil)
	}
	return exec.Evaluate(ctx, in)
}

// ExecuteGovernedTool executes a policy-approved read/write tool idempotently
// and logs the tool observation externally in agent_turns.
func (a *Activities) ExecuteGovernedTool(ctx context.Context, in tools.ExecInput) (tools.ExecOutput, error) {
	exec := a.ToolExec
	if exec == nil {
		exec = tools.NewExecutor(a.Store, nil)
	}
	out, err := exec.Execute(ctx, in)
	if err != nil {
		return out, err
	}
	if a.Store != nil && in.TenantID != "" {
		raw, _ := json.Marshal(out)
		_ = a.Store.AppendAgentTurn(ctx, ledger.AgentTurn{
			TenantID:    in.TenantID,
			WorkflowID:  in.WorkflowID,
			TurnNo:      in.TurnNo,
			Role:        "tool",
			Content:     string(raw),
			ToolCallID:  in.ToolCallID,
			ToolName:    in.ToolName,
			SummaryStub: out.SummaryStub,
		})
	}
	return out, nil
}

// RecordAgentTurnInput appends a synthetic observation (DENY_REPLAN, OWNER_REJECTED,
// child delegation result, security block) into externalized agent_turns.
type RecordAgentTurnInput struct {
	TenantID       string         `json:"tenant_id"`
	WorkflowID     string         `json:"workflow_id"`
	TurnNo         int            `json:"turn_no"`
	Role           string         `json:"role"`
	Content        string         `json:"content"`
	ToolCallID     string         `json:"tool_call_id,omitempty"`
	ToolName       string         `json:"tool_name,omitempty"`
	SummaryStub    string         `json:"summary_stub,omitempty"`
	SecurityLog    bool           `json:"security_log,omitempty"`
	AgentName      string         `json:"agent_name,omitempty"`
	SenderRole     string         `json:"sender_role,omitempty"`
	IdempotencyKey string         `json:"idempotency_key,omitempty"`
	RiskTier       string         `json:"risk_tier,omitempty"`
	PolicyVerdict  string         `json:"policy_verdict,omitempty"`
	Args           map[string]any `json:"args,omitempty"`
}

// RecordAgentTurn appends one externalized observation row (and optional
// tool_executions denial receipt + security harness audit alert).
func (a *Activities) RecordAgentTurn(ctx context.Context, in RecordAgentTurnInput) error {
	if a.Store == nil || in.TenantID == "" {
		return nil
	}
	if err := a.Store.AppendAgentTurn(ctx, ledger.AgentTurn{
		TenantID:    in.TenantID,
		WorkflowID:  in.WorkflowID,
		TurnNo:      in.TurnNo,
		Role:        in.Role,
		Content:     in.Content,
		ToolCallID:  in.ToolCallID,
		ToolName:    in.ToolName,
		SummaryStub: in.SummaryStub,
	}); err != nil {
		return err
	}
	// Low DDQ finding: persist policy-blocked/denied tool calls into tool_executions
	// so compliance audits and the Agent Harness UI see every denied attempt.
	if in.PolicyVerdict != "" && in.IdempotencyKey != "" && in.ToolName != "" {
		tier := in.RiskTier
		if tier == "" {
			tier = policy.Tier3Prohibited
		}
		argsRaw, _ := json.Marshal(in.Args)
		resRaw := json.RawMessage(in.Content)
		if !json.Valid(resRaw) {
			resRaw, _ = json.Marshal(map[string]string{"message": in.Content})
		}
		_, _, _ = a.Store.ClaimToolExecution(ctx, ledger.ToolExecution{
			TenantID:       in.TenantID,
			WorkflowID:     in.WorkflowID,
			AgentName:      in.AgentName,
			TurnNo:         in.TurnNo,
			ToolCallID:     in.ToolCallID,
			ToolName:       in.ToolName,
			RiskTier:       tier,
			IdempotencyKey: in.IdempotencyKey,
			ArgsHash:       policy.CanonicalArgsHash(in.ToolName, in.Args),
			ArgsJSON:       argsRaw,
			PolicyVerdict:  in.PolicyVerdict,
			Status:         "DENIED",
			ResultJSON:     resRaw,
		})
	}
	if in.SecurityLog {
		_ = a.Store.RecordHarnessRun(ctx, ledger.HarnessRun{
			TenantID:     in.TenantID,
			HarnessName:  "autonomous_" + in.AgentName,
			Intent:       "AUTONOMOUS_AGENT",
			SenderRole:   in.SenderRole,
			Prompt:       in.ToolName,
			Answer:       in.Content,
			BlockedTools: []string{in.ToolName},
			Source:       "policy-sandbox",
			Verified:     false,
		})
	}
	return nil
}

// UpdateAgentSession persists mission status, token usage, and final summary.
func (a *Activities) UpdateAgentSession(ctx context.Context, sess ledger.AgentSession) error {
	if a.Store == nil || sess.TenantID == "" {
		return nil
	}
	return a.Store.UpsertAgentSession(ctx, sess)
}

// CompactMemoryInput condenses older turns into a compact rolling summary before ContinueAsNew.
type CompactMemoryInput struct {
	TenantID       string `json:"tenant_id"`
	WorkflowID     string `json:"workflow_id"`
	AgentName      string `json:"agent_name"`
	PriorSummary   string `json:"prior_summary"`
	CompletedGoals int    `json:"completed_goals"`
}

// CompactAgentMemory builds a structured rolling summary from Postgres turns
// so Temporal ContinueAsNew carries <10 KB of crisp context across months.
func (a *Activities) CompactAgentMemory(ctx context.Context, in CompactMemoryInput) (string, error) {
	if a.Store == nil || in.TenantID == "" {
		return in.PriorSummary, nil
	}
	turns, err := a.Store.LoadAgentTurnsForContext(ctx, in.TenantID, in.WorkflowID, 20, 2)
	if err != nil {
		return in.PriorSummary, err
	}
	var lines []string
	if in.PriorSummary != "" {
		lines = append(lines, in.PriorSummary)
	}
	for _, t := range turns {
		if t.Role == "assistant" && t.Content != "" {
			lines = append(lines, fmt.Sprintf("Turn %d (%s): %s", t.TurnNo, in.AgentName, truncate(t.Content, 160)))
		} else if t.Role == "tool" && t.SummaryStub != "" {
			lines = append(lines, t.SummaryStub)
		}
	}
	summary := strings.Join(lines, "\n")
	if len(summary) > 3000 {
		summary = summary[len(summary)-3000:]
	}
	return summary, nil
}

// overTokenBudget reports whether the tenant has already used its daily LLM
// token budget. Lookup failures (e.g. no usage row yet today) never block.
func (a *Activities) overTokenBudget(ctx context.Context, tenantID string) (bool, int, int) {
	if a.Store == nil || tenantID == "" {
		return false, 0, 0
	}
	t, err := a.Store.GetTenant(ctx, tenantID)
	if err != nil {
		return false, 0, 0
	}
	budget := t.Policy.EffectiveAutonomy().DailyTokenBudget
	u, err := a.Store.GetDailyUsage(ctx, tenantID)
	if err != nil || budget <= 0 {
		return false, 0, budget
	}
	return u.TokensUsed >= budget, u.TokensUsed, budget
}
