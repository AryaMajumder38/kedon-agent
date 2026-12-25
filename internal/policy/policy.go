// Package policy implements the deterministic Policy Decision Point (PDP),
// CaMeL data-provenance taint enforcer, loop detector, and circuit breakers
// that govern every autonomous agent read/write tool call.
package policy

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/AryaMajumder38/sutr-os/internal/domain"
)

// Risk tiers classify every tool call's blast radius.
const (
	Tier0Read       = "TIER_0_READ"
	Tier1AutoWrite  = "TIER_1_AUTO_WRITE"
	Tier2HITL       = "TIER_2_HITL"
	Tier3Prohibited = "TIER_3_PROHIBITED"
)

// Policy verdicts drive the self-correcting durable agent loop.
const (
	VerdictAllow        = "ALLOW"
	VerdictNeedApproval = "NEED_APPROVAL"
	VerdictDenyReplan   = "DENY_REPLAN"
	VerdictBlockFatal   = "BLOCK_FATAL"
)

// CaMeL provenance taint levels (arXiv:2503.18813).
const (
	TaintTrusted           = "TRUSTED"
	TaintUntrustedExternal = "UNTRUSTED_EXTERNAL"
)

// NumericBound validates a numeric tool argument before DB/policy execution.
type NumericBound struct {
	Min float64
	Max float64
}

// ToolMeta describes the static governance contract for one tool.
type ToolMeta struct {
	Name           string                  `json:"name"`
	DefaultTier    string                  `json:"default_tier"`
	AllowedAgents  []string                `json:"allowed_agents"`
	AllowedRoles   []string                `json:"allowed_roles,omitempty"`
	Mutating       bool                    `json:"mutating"`
	SensitiveSink  bool                    `json:"sensitive_sink"` // blocked when TaintLevel == UNTRUSTED_EXTERNAL
	RequiredFields []string                `json:"required_fields,omitempty"`
	NumericBounds  map[string]NumericBound `json:"numeric_bounds,omitempty"`
}

// Request carries everything the deterministic Policy Engine needs to judge a tool call.
type Request struct {
	TenantPolicy        domain.Policy
	AgentName           string
	SenderRole          string
	TaintLevel          string
	Tool                ToolMeta
	Args                map[string]any
	DailyTokensUsed     int
	DailySpendUsedPaise int64
	DelegationDepth     int
	Ancestors           []string
	TargetAgent         string
	TargetLotStatus     string
	StageRequiredRole   string
	TargetKarigarRole   string
	TargetKarigarName   string
	ReworkPct           float64
	EstimatedSpend      int64
	OrderAssessment     *domain.Assessment
}

// Verdict is the structured decision returned by Engine.Evaluate.
// On DENY_REPLAN, Constraints and SuggestedFix are serialized back to the LLM
// so the agent self-corrects cleanly on the next turn.
type Verdict struct {
	Decision         string         `json:"decision"`
	EffectiveTier    string         `json:"effective_tier"`
	ErrorCode        string         `json:"error_code,omitempty"`
	Message          string         `json:"message,omitempty"`
	Constraints      map[string]any `json:"constraints,omitempty"`
	SuggestedFix     string         `json:"suggested_fix,omitempty"`
	ApprovalQuestion string         `json:"approval_question,omitempty"`
	ApprovalOptions  []string       `json:"approval_options,omitempty"`
}

// Engine evaluates autonomous tool calls against factory Policy, RBAC, CaMeL
// taint labels, and schema bounds. Zero I/O, 100% deterministic.
type Engine struct{}

// Evaluate judges one tool call and returns a structured governance Verdict.
func (Engine) Evaluate(req Request) Verdict {
	autonomy := req.TenantPolicy.EffectiveAutonomy()
	tier := req.Tool.DefaultTier
	if override, ok := autonomy.ToolTierOverrides[req.Tool.Name]; ok && override != "" {
		tier = override
	}
	if tier == "" {
		tier = Tier3Prohibited
	}

	// 1. Explicit Tier-3 prohibition.
	if tier == Tier3Prohibited {
		return Verdict{
			Decision:      VerdictBlockFatal,
			EffectiveTier: Tier3Prohibited,
			ErrorCode:     "TOOL_PROHIBITED",
			Message:       fmt.Sprintf("Tool %q is strictly prohibited.", req.Tool.Name),
		}
	}

	// 2. Per-tenant runtime kill-switch.
	if slices.Contains(autonomy.DisabledTools, req.Tool.Name) {
		return Verdict{
			Decision:      VerdictDenyReplan,
			EffectiveTier: tier,
			ErrorCode:     "TOOL_DISABLED",
			Message:       fmt.Sprintf("Tool %q is disabled by this factory's autonomy policy.", req.Tool.Name),
			SuggestedFix:  "Use an alternative allowed tool or call escalate_to_owner.",
		}
	}

	// 3. Per-agent least-privilege allowlist.
	if len(req.Tool.AllowedAgents) > 0 && !slices.Contains(req.Tool.AllowedAgents, req.AgentName) {
		return Verdict{
			Decision:      VerdictBlockFatal,
			EffectiveTier: Tier3Prohibited,
			ErrorCode:     "AGENT_TOOL_FORBIDDEN",
			Message:       fmt.Sprintf("Agent %q is not permitted to invoke tool %q.", req.AgentName, req.Tool.Name),
		}
	}

	// 4. Fail-closed RBAC (empty role is NEVER upgraded to owner).
	role := strings.ToLower(strings.TrimSpace(req.SenderRole))
	if role == "" {
		return Verdict{
			Decision:      VerdictBlockFatal,
			EffectiveTier: Tier3Prohibited,
			ErrorCode:     "RBAC_MISSING_ROLE",
			Message:       "Missing sender_role; failing closed.",
		}
	}
	if len(req.Tool.AllowedRoles) > 0 && !slices.Contains(req.Tool.AllowedRoles, role) {
		return Verdict{
			Decision:      VerdictBlockFatal,
			EffectiveTier: Tier3Prohibited,
			ErrorCode:     "RBAC_FORBIDDEN",
			Message:       fmt.Sprintf("Role %q cannot invoke tool %q.", role, req.Tool.Name),
		}
	}

	// 5. DeepMind CaMeL taint enforcement: untrusted external WhatsApp text can
	// NEVER flow into financial, PO, order-creation, or destructive sinks.
	if req.TaintLevel == TaintUntrustedExternal && req.Tool.SensitiveSink {
		return Verdict{
			Decision:      VerdictBlockFatal,
			EffectiveTier: Tier3Prohibited,
			ErrorCode:     "CAMEL_TAINT_VIOLATION",
			Message:       fmt.Sprintf("Blocked %q: untrusted external message data cannot trigger sensitive financial/order mutations.", req.Tool.Name),
			Constraints:   map[string]any{"taint_level": req.TaintLevel, "sensitive_sink": true},
			SuggestedFix:  "Publish the verified fact to shared_context or call escalate_to_owner for human approval.",
		}
	}

	// 6. Per-tenant daily token budget cap. escalate_to_owner stays exempt so an
	// agent that runs out of budget mid-mission can still hand off to a human
	// instead of silently dropping a live factory disruption.
	if autonomy.DailyTokenBudget > 0 && req.DailyTokensUsed >= autonomy.DailyTokenBudget && req.Tool.Name != "escalate_to_owner" {
		return Verdict{
			Decision:      VerdictBlockFatal,
			EffectiveTier: Tier3Prohibited,
			ErrorCode:     "DAILY_TOKEN_BUDGET_EXCEEDED",
			Message:       fmt.Sprintf("Daily token budget reached (%d/%d tokens).", req.DailyTokensUsed, autonomy.DailyTokenBudget),
		}
	}

	// 7. Strict required-field & numeric-bounds validation (self-correctable).
	if v, bad := validateSchema(req.Tool, req.Args, tier); bad {
		return v
	}

	// 8. Multi-agent delegation DAG cycle & depth checks.
	if req.Tool.Name == "delegate_to_agent" {
		target := strings.ToLower(strings.TrimSpace(req.TargetAgent))
		if target == "" {
			target = strings.ToLower(strings.TrimSpace(asString(req.Args["target_agent"])))
		}
		if target == req.AgentName || slices.Contains(req.Ancestors, target) {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "DELEGATION_CYCLE",
				Message:       fmt.Sprintf("Delegation cycle blocked: %q is already in ancestor chain %v.", target, req.Ancestors),
				Constraints:   map[string]any{"ancestors": req.Ancestors},
				SuggestedFix:  "Handle the step directly with your own tools or return your findings to the calling agent.",
			}
		}
		if req.DelegationDepth >= autonomy.MaxDelegationDepth {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "DELEGATION_DEPTH_EXCEEDED",
				Message:       fmt.Sprintf("Delegation depth %d reached factory cap %d.", req.DelegationDepth, autonomy.MaxDelegationDepth),
				Constraints:   map[string]any{"max_delegation_depth": autonomy.MaxDelegationDepth},
				SuggestedFix:  "Complete this step directly without further delegation or escalate to owner.",
			}
		}
	}

	// 9. Domain-specific self-correcting guardrails for autonomous write tools.
	switch req.Tool.Name {
	case "reassign_lot_cas", "split_lot_cas":
		if req.TargetLotStatus != "" && req.TargetLotStatus != domain.LotIssued && req.TargetLotStatus != domain.LotLate {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "LOT_NOT_ACTIVE",
				Message:       fmt.Sprintf("Lot is in status %q and cannot be reassigned or split.", req.TargetLotStatus),
				SuggestedFix:  "Inspect open lots via list_open_lots before attempting reassignment.",
			}
		}
		if req.StageRequiredRole != "" && req.TargetKarigarRole != "" && !strings.EqualFold(req.StageRequiredRole, req.TargetKarigarRole) {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "KARIGAR_ROLE_MISMATCH",
				Message:       fmt.Sprintf("Cannot assign %s work to %s (role=%q; required=%q).", req.StageRequiredRole, req.TargetKarigarName, req.TargetKarigarRole, req.StageRequiredRole),
				Constraints:   map[string]any{"required_role": req.StageRequiredRole, "got_role": req.TargetKarigarRole},
				SuggestedFix:  fmt.Sprintf("Call list_karigars(role=%q) and pick a karigar with matching role and rework <= %.1f%%.", req.StageRequiredRole, autonomy.MaxAutoReworkPct),
			}
		}
		if req.ReworkPct > autonomy.MaxAutoReworkPct {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "KARIGAR_REWORK_EXCEEDS_CAP",
				Message:       fmt.Sprintf("%s has %.1f%% historical rework rate, exceeding factory auto-assign cap of %.1f%%.", req.TargetKarigarName, req.ReworkPct, autonomy.MaxAutoReworkPct),
				Constraints:   map[string]any{"rework_pct": req.ReworkPct, "max_auto_rework_pct": autonomy.MaxAutoReworkPct},
				SuggestedFix:  fmt.Sprintf("Select a different %s with rework rate <= %.1f%%.", req.StageRequiredRole, autonomy.MaxAutoReworkPct),
			}
		}
		if autonomy.AutoReassignEnabled != nil && !*autonomy.AutoReassignEnabled {
			return Verdict{
				Decision:         VerdictNeedApproval,
				EffectiveTier:    Tier2HITL,
				Message:          "Auto-reassignment is disabled by factory policy; owner approval required.",
				ApprovalQuestion: fmt.Sprintf("Approve %s for lot %v to %s?", req.Tool.Name, req.Args["lot_code"], req.TargetKarigarName),
				ApprovalOptions:  []string{domain.DecisionApprove, domain.DecisionReject},
			}
		}

	case "raise_purchase_order":
		if autonomy.DailyAutoSpendLimitPaise > 0 && req.DailySpendUsedPaise+req.EstimatedSpend > autonomy.DailyAutoSpendLimitPaise {
			return Verdict{
				Decision:      VerdictNeedApproval,
				EffectiveTier: Tier2HITL,
				ErrorCode:     "DAILY_SPEND_CAP_EXCEEDED",
				Message: fmt.Sprintf("PO (%s) would push daily autonomous spend to %s, exceeding factory daily cap of %s.",
					domain.Rupees(req.EstimatedSpend), domain.Rupees(req.DailySpendUsedPaise+req.EstimatedSpend), domain.Rupees(autonomy.DailyAutoSpendLimitPaise)),
				Constraints: map[string]any{
					"daily_spend_used_paise":       req.DailySpendUsedPaise,
					"estimated_spend_paise":        req.EstimatedSpend,
					"daily_auto_spend_limit_paise": autonomy.DailyAutoSpendLimitPaise,
				},
				ApprovalQuestion: fmt.Sprintf("Approve fabric PO for %v m of %v (%s)? Daily autonomous spend would reach %s (cap %s).",
					req.Args["meters"], req.Args["sku"], domain.Rupees(req.EstimatedSpend),
					domain.Rupees(req.DailySpendUsedPaise+req.EstimatedSpend), domain.Rupees(autonomy.DailyAutoSpendLimitPaise)),
				ApprovalOptions: []string{domain.DecisionApprove, domain.DecisionReject},
			}
		}
		if req.EstimatedSpend > autonomy.MaxAutoPOPaise {
			return Verdict{
				Decision:      VerdictNeedApproval,
				EffectiveTier: Tier2HITL,
				Message:       fmt.Sprintf("PO value %s exceeds autonomous PO ceiling of %s.", domain.Rupees(req.EstimatedSpend), domain.Rupees(autonomy.MaxAutoPOPaise)),
				Constraints:   map[string]any{"estimated_spend_paise": req.EstimatedSpend, "max_auto_po_paise": autonomy.MaxAutoPOPaise},
				ApprovalQuestion: fmt.Sprintf("Agent %s wants to raise a fabric PO for %v m of %v (%s, above %s auto-PO limit). Approve?",
					req.AgentName, req.Args["meters"], req.Args["sku"], domain.Rupees(req.EstimatedSpend), domain.Rupees(autonomy.MaxAutoPOPaise)),
				ApprovalOptions: []string{domain.DecisionApprove, domain.DecisionReject},
			}
		}

	case "create_and_start_order":
		if req.OrderAssessment != nil && !req.OrderAssessment.AutoAccept {
			return Verdict{
				Decision:      VerdictNeedApproval,
				EffectiveTier: Tier2HITL,
				Message:       "Order falls outside auto-accept policy: " + strings.Join(req.OrderAssessment.Reasons, "; "),
				Constraints:   map[string]any{"reasons": req.OrderAssessment.Reasons, "margin_pct": req.OrderAssessment.MarginPct},
				ApprovalQuestion: fmt.Sprintf("Approve new order for %v (%v %v at ₹%v; margin %.1f%%)? Flagged: %s.",
					req.Args["buyer_name"], req.Args["quantity"], req.Args["item_name"], req.Args["unit_price_rupees"],
					req.OrderAssessment.MarginPct, strings.Join(req.OrderAssessment.Reasons, "; ")),
				ApprovalOptions: []string{domain.DecisionApprove, domain.DecisionReject},
			}
		}

	case "propose_vendor_payout":
		// DDQ Finding #10: refuse premature payout proposals on still-open lots so
		// they cannot reserve the (tenant, lot, stage) unique slot and block the
		// genuine close-lot payout when goods return.
		if req.TargetLotStatus == domain.LotIssued || req.TargetLotStatus == domain.LotLate {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "LOT_NOT_CLOSED",
				Message:       fmt.Sprintf("Lot is still open (%s); Sutr pays karigars automatically once returned goods are reconciled.", req.TargetLotStatus),
				Constraints:   map[string]any{"lot_status": req.TargetLotStatus},
				SuggestedFix:  "Wait for lot return reconciliation before proposing a vendor payout, or record an advisory note.",
			}
		}
		if autonomy.DailyAutoSpendLimitPaise > 0 && req.DailySpendUsedPaise+req.EstimatedSpend > autonomy.DailyAutoSpendLimitPaise {
			return Verdict{
				Decision:      VerdictNeedApproval,
				EffectiveTier: Tier2HITL,
				ErrorCode:     "DAILY_SPEND_CAP_EXCEEDED",
				Message: fmt.Sprintf("Payout (%s) would push daily autonomous spend to %s, exceeding daily cap of %s.",
					domain.Rupees(req.EstimatedSpend), domain.Rupees(req.DailySpendUsedPaise+req.EstimatedSpend), domain.Rupees(autonomy.DailyAutoSpendLimitPaise)),
				ApprovalQuestion: fmt.Sprintf("Approve vendor payout of %s for lot %v? (Daily spend cap %s exceeded.)",
					domain.Rupees(req.EstimatedSpend), req.Args["lot_code"], domain.Rupees(autonomy.DailyAutoSpendLimitPaise)),
				ApprovalOptions: []string{domain.DecisionApprove, domain.DecisionReject},
			}
		}
		if req.EstimatedSpend > req.TenantPolicy.AutoPayLimitPaise {
			return Verdict{
				Decision:      VerdictNeedApproval,
				EffectiveTier: Tier2HITL,
				Message:       fmt.Sprintf("Payout %s exceeds auto-pay limit %s.", domain.Rupees(req.EstimatedSpend), domain.Rupees(req.TenantPolicy.AutoPayLimitPaise)),
				ApprovalQuestion: fmt.Sprintf("Approve vendor payout of %s for lot %v? (Exceeds %s auto-pay cap.)",
					domain.Rupees(req.EstimatedSpend), req.Args["lot_code"], domain.Rupees(req.TenantPolicy.AutoPayLimitPaise)),
				ApprovalOptions: []string{domain.DecisionApprove, domain.DecisionReject},
			}
		}
	}

	// 10. Default Tier-2 HITL tools (e.g. close_lot_short, cancel_order).
	if tier == Tier2HITL {
		return Verdict{
			Decision:         VerdictNeedApproval,
			EffectiveTier:    Tier2HITL,
			Message:          fmt.Sprintf("Tool %q requires explicit owner approval.", req.Tool.Name),
			ApprovalQuestion: fmt.Sprintf("Agent %s requests approval to run %s with args %v. Approve?", req.AgentName, req.Tool.Name, req.Args),
			ApprovalOptions:  []string{domain.DecisionApprove, domain.DecisionReject},
		}
	}

	return Verdict{Decision: VerdictAllow, EffectiveTier: tier}
}

func validateSchema(tool ToolMeta, args map[string]any, tier string) (Verdict, bool) {
	for _, field := range tool.RequiredFields {
		v, ok := args[field]
		if !ok || v == nil {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "MISSING_REQUIRED_FIELD",
				Message:       fmt.Sprintf("Tool %q requires field %q.", tool.Name, field),
				Constraints:   map[string]any{"required_fields": tool.RequiredFields},
				SuggestedFix:  fmt.Sprintf("Retry %s including non-empty %q.", tool.Name, field),
			}, true
		}
		if s, isStr := v.(string); isStr && strings.TrimSpace(s) == "" {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "EMPTY_REQUIRED_FIELD",
				Message:       fmt.Sprintf("Tool %q field %q must not be empty.", tool.Name, field),
				SuggestedFix:  fmt.Sprintf("Provide a concrete non-empty value for %q.", field),
			}, true
		}
	}
	for field, bound := range tool.NumericBounds {
		raw, ok := args[field]
		if !ok || raw == nil {
			continue
		}
		n, ok := asFloat(raw)
		if !ok || math.IsNaN(n) || math.IsInf(n, 0) {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "INVALID_NUMBER",
				Message:       fmt.Sprintf("Tool %q field %q must be a valid finite number.", tool.Name, field),
				SuggestedFix:  fmt.Sprintf("Pass a finite number in [%.2f, %.2f] for %q.", bound.Min, bound.Max, field),
			}, true
		}
		if n < bound.Min || n > bound.Max {
			return Verdict{
				Decision:      VerdictDenyReplan,
				EffectiveTier: tier,
				ErrorCode:     "NUMERIC_OUT_OF_BOUNDS",
				Message:       fmt.Sprintf("Tool %q field %q=%.2f is outside allowed range [%.2f, %.2f].", tool.Name, field, n, bound.Min, bound.Max),
				Constraints:   map[string]any{"field": field, "min": bound.Min, "max": bound.Max},
				SuggestedFix:  fmt.Sprintf("Adjust %q to fall within [%.2f, %.2f].", field, bound.Min, bound.Max),
			}, true
		}
	}
	return Verdict{}, false
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	default:
		return 0, false
	}
}
