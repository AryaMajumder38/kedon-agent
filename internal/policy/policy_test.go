package policy

import (
	"testing"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/domain"
)

func TestPolicyEngine_SelfCorrectionOnRoleAndRework(t *testing.T) {
	eng := Engine{}
	p := domain.DefaultPolicy()
	tool := ToolMeta{
		Name:           "reassign_lot_cas",
		DefaultTier:    Tier1AutoWrite,
		AllowedAgents:  []string{domain.AgentOps, domain.AgentSupervisor},
		AllowedRoles:   []string{"owner", "manager", "system"},
		Mutating:       true,
		RequiredFields: []string{"lot_code", "to_karigar", "expected_version"},
	}

	// Wrong role -> DENY_REPLAN with structured fix.
	v := eng.Evaluate(Request{
		TenantPolicy:      p,
		AgentName:         domain.AgentOps,
		SenderRole:        "system",
		TaintLevel:        TaintTrusted,
		Tool:              tool,
		Args:              map[string]any{"lot_code": "M0052", "to_karigar": "Imran", "expected_version": 1},
		TargetLotStatus:   domain.LotLate,
		StageRequiredRole: "tailor",
		TargetKarigarRole: "embroiderer",
		TargetKarigarName: "Imran Zari Work",
	})
	if v.Decision != VerdictDenyReplan || v.ErrorCode != "KARIGAR_ROLE_MISMATCH" || v.SuggestedFix == "" {
		t.Fatalf("expected KARIGAR_ROLE_MISMATCH DENY_REPLAN, got %+v", v)
	}

	// High rework (Bablu 18% > 10% cap) -> DENY_REPLAN.
	v = eng.Evaluate(Request{
		TenantPolicy:      p,
		AgentName:         domain.AgentOps,
		SenderRole:        "system",
		TaintLevel:        TaintTrusted,
		Tool:              tool,
		Args:              map[string]any{"lot_code": "M0052", "to_karigar": "Bablu", "expected_version": 1},
		TargetLotStatus:   domain.LotLate,
		StageRequiredRole: "tailor",
		TargetKarigarRole: "tailor",
		TargetKarigarName: "Bablu",
		ReworkPct:         18.0,
	})
	if v.Decision != VerdictDenyReplan || v.ErrorCode != "KARIGAR_REWORK_EXCEEDS_CAP" {
		t.Fatalf("expected KARIGAR_REWORK_EXCEEDS_CAP, got %+v", v)
	}

	// Healthy tailor (Salma 2% rework) -> ALLOW Tier 1!
	v = eng.Evaluate(Request{
		TenantPolicy:      p,
		AgentName:         domain.AgentOps,
		SenderRole:        "system",
		TaintLevel:        TaintTrusted,
		Tool:              tool,
		Args:              map[string]any{"lot_code": "M0052", "to_karigar": "Salma", "expected_version": 1},
		TargetLotStatus:   domain.LotLate,
		StageRequiredRole: "tailor",
		TargetKarigarRole: "tailor",
		TargetKarigarName: "Salma",
		ReworkPct:         2.0,
	})
	if v.Decision != VerdictAllow || v.EffectiveTier != Tier1AutoWrite {
		t.Fatalf("expected ALLOW TIER_1_AUTO_WRITE for Salma, got %+v", v)
	}
}

func TestPolicyEngine_CaMeLTaintBlocksSensitiveSinks(t *testing.T) {
	eng := Engine{}
	v := eng.Evaluate(Request{
		TenantPolicy: domain.DefaultPolicy(),
		AgentName:    domain.AgentFinance,
		SenderRole:   "system",
		TaintLevel:   TaintUntrustedExternal,
		Tool: ToolMeta{
			Name:          "propose_vendor_payout",
			DefaultTier:   Tier1AutoWrite,
			AllowedAgents: []string{domain.AgentFinance},
			AllowedRoles:  []string{"owner", "system"},
			Mutating:      true,
			SensitiveSink: true,
		},
		Args:           map[string]any{"lot_code": "M0051", "amount_rupees": 5000},
		EstimatedSpend: 500_000,
	})
	if v.Decision != VerdictBlockFatal || v.ErrorCode != "CAMEL_TAINT_VIOLATION" || v.EffectiveTier != Tier3Prohibited {
		t.Fatalf("untrusted external message MUST be hard-blocked on sensitive financial sink, got %+v", v)
	}
}

func TestPolicyEngine_Tier2PromotionAndDelegationCycle(t *testing.T) {
	eng := Engine{}
	p := domain.DefaultPolicy() // AutoPayLimit = ₹25k -> MaxAutoPO = ₹50k

	// ₹60k PO promotes to Tier 2 HITL.
	v := eng.Evaluate(Request{
		TenantPolicy:   p,
		AgentName:      domain.AgentProcurement,
		SenderRole:     "owner",
		TaintLevel:     TaintTrusted,
		Tool:           ToolMeta{Name: "raise_purchase_order", DefaultTier: Tier1AutoWrite, AllowedAgents: []string{domain.AgentProcurement}, Mutating: true, SensitiveSink: true},
		Args:           map[string]any{"sku": "cambric-ivory", "meters": 500.0},
		EstimatedSpend: 60_000_00,
	})
	if v.Decision != VerdictNeedApproval || v.EffectiveTier != Tier2HITL {
		t.Fatalf("expected Tier 2 HITL for ₹60k PO, got %+v", v)
	}

	// Delegation cycle A -> B -> A blocked.
	v = eng.Evaluate(Request{
		TenantPolicy:    p,
		AgentName:       domain.AgentOps,
		SenderRole:      "system",
		TaintLevel:      TaintTrusted,
		Tool:            ToolMeta{Name: "delegate_to_agent", DefaultTier: Tier1AutoWrite, AllowedAgents: []string{domain.AgentOps}},
		Args:            map[string]any{"target_agent": "manager", "objective": "loop"},
		DelegationDepth: 1,
		Ancestors:       []string{"manager", "ops"},
		TargetAgent:     "manager",
	})
	if v.Decision != VerdictDenyReplan || v.ErrorCode != "DELEGATION_CYCLE" {
		t.Fatalf("expected DELEGATION_CYCLE, got %+v", v)
	}
}

func TestLoopDetectorAndCircuitBreaker(t *testing.T) {
	ld := &LoopDetector{WindowSize: 10}
	fpA := CanonicalArgsHash("list_karigars", map[string]any{"role": "tailor"})
	fpB := CanonicalArgsHash("get_lot", map[string]any{"lot_code": "M0052"})

	if _, act := ld.Observe(fpA); act != LoopOK {
		t.Fatalf("1st call should be OK, got %s", act)
	}
	if _, act := ld.Observe(fpA); act != LoopWarnReplan {
		t.Fatalf("2nd identical call should WARN_REPLAN, got %s", act)
	}
	if _, act := ld.Observe(fpA); act != LoopTripBreaker {
		t.Fatalf("3rd identical call should TRIP_BREAKER, got %s", act)
	}

	// Oscillation A -> B -> A -> B detection.
	osc := &LoopDetector{WindowSize: 10}
	osc.Observe(fpA)
	osc.Observe(fpB)
	osc.Observe(fpA)
	if _, act := osc.Observe(fpB); act != LoopTripBreaker {
		t.Fatalf("oscillation A->B->A->B must trip breaker, got %s", act)
	}

	// Circuit breaker opens at 3 failures and transitions to HALF_OPEN after cooldown.
	now := time.Now()
	cb := NewCircuitBreaker(3, 10*time.Second)
	cb.now = func() time.Time { return now }
	cb.RecordFailure("send_whatsapp")
	cb.RecordFailure("send_whatsapp")
	if ok, _ := cb.Allow("send_whatsapp"); !ok {
		t.Fatal("should stay closed before threshold")
	}
	cb.RecordFailure("send_whatsapp")
	if ok, st := cb.Allow("send_whatsapp"); ok || st != CircuitOpen {
		t.Fatalf("expected OPEN after 3 failures, got ok=%v state=%s", ok, st)
	}
	now = now.Add(11 * time.Second)
	if ok, st := cb.Allow("send_whatsapp"); !ok || st != CircuitHalfOpen {
		t.Fatalf("expected HALF_OPEN after cooldown, got ok=%v state=%s", ok, st)
	}
	cb.RecordSuccess("send_whatsapp")
	if ok, st := cb.Allow("send_whatsapp"); !ok || st != CircuitClosed {
		t.Fatalf("expected CLOSED after success, got ok=%v state=%s", ok, st)
	}
}

func TestDDQ9_DailyAutoSpendCapPromotesToHITL(t *testing.T) {
	eng := Engine{}
	p := domain.DefaultPolicy()
	p.Autonomy.MaxAutoPOPaise = 50_000_00
	p.Autonomy.DailyAutoSpendLimitPaise = 100_000_00 // ₹1,00,000 daily ceiling

	poTool := ToolMeta{
		Name: "raise_purchase_order", DefaultTier: Tier1AutoWrite,
		AllowedAgents: []string{"procurement"}, AllowedRoles: []string{"owner", "system"},
		Mutating: true, SensitiveSink: true, RequiredFields: []string{"sku", "meters", "reason"},
	}

	// Each PO is ₹30,000 (< ₹50,000 per-PO cap), but ₹90,000 already spent today -> ₹1,20,000 exceeds daily cap!
	v := eng.Evaluate(Request{
		TenantPolicy: p, AgentName: "procurement", SenderRole: "owner", TaintLevel: TaintTrusted,
		Tool: poTool, Args: map[string]any{"sku": "cambric-ivory", "meters": 250.0, "reason": "restock"},
		DailySpendUsedPaise: 90_000_00,
		EstimatedSpend:      30_000_00,
	})
	if v.Decision != VerdictNeedApproval || v.ErrorCode != "DAILY_SPEND_CAP_EXCEEDED" {
		t.Fatalf("expected NEED_APPROVAL(DAILY_SPEND_CAP_EXCEEDED), got %+v", v)
	}
}

func TestDDQ10_PrematureVendorPayoutOnOpenLotDenied(t *testing.T) {
	eng := Engine{}
	p := domain.DefaultPolicy()
	payTool := ToolMeta{
		Name: "propose_vendor_payout", DefaultTier: Tier1AutoWrite,
		AllowedAgents: []string{"finance"}, AllowedRoles: []string{"owner", "system"},
		Mutating: true, SensitiveSink: true, RequiredFields: []string{"lot_code", "amount_rupees", "reason"},
	}

	v := eng.Evaluate(Request{
		TenantPolicy: p, AgentName: "finance", SenderRole: "owner", TaintLevel: TaintTrusted,
		Tool: payTool, Args: map[string]any{"lot_code": "M0051", "amount_rupees": 20000.0, "reason": "early bill"},
		TargetLotStatus: domain.LotIssued,
		EstimatedSpend:  20_000_00,
	})
	if v.Decision != VerdictDenyReplan || v.ErrorCode != "LOT_NOT_CLOSED" {
		t.Fatalf("expected DENY_REPLAN(LOT_NOT_CLOSED) for premature payout on open lot, got %+v", v)
	}
}

func TestDailyTokenBudget_BlocksToolsButNotEscalation(t *testing.T) {
	eng := Engine{}
	p := domain.DefaultPolicy()
	p.Autonomy.DailyTokenBudget = 1000
	base := Request{
		TenantPolicy:    p,
		AgentName:       domain.AgentSupervisor,
		SenderRole:      "owner",
		TaintLevel:      TaintTrusted,
		DailyTokensUsed: 1500,
	}

	read := base
	read.Tool = ToolMeta{Name: "get_fabric_stock", DefaultTier: Tier0Read, AllowedAgents: []string{domain.AgentSupervisor}, AllowedRoles: []string{"owner"}}
	if v := eng.Evaluate(read); v.ErrorCode != "DAILY_TOKEN_BUDGET_EXCEEDED" {
		t.Fatalf("over-budget tool should be blocked, got %+v", v)
	}

	esc := base
	esc.Tool = ToolMeta{Name: "escalate_to_owner", DefaultTier: Tier1AutoWrite, AllowedAgents: []string{domain.AgentSupervisor}, AllowedRoles: []string{"owner"}, RequiredFields: []string{"question"}}
	esc.Args = map[string]any{"question": "Budget exhausted while handling a machine breakdown - how to proceed?"}
	if v := eng.Evaluate(esc); v.ErrorCode == "DAILY_TOKEN_BUDGET_EXCEEDED" || v.Decision == VerdictBlockFatal {
		t.Fatalf("escalate_to_owner must stay available over budget, got %+v", v)
	}
}
