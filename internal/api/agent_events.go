package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/domain"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/policy"
	"github.com/AryaMajumder38/sutr-os/internal/tools"
	"github.com/AryaMajumder38/sutr-os/internal/workflow"
)

// AgentEvent is one structured event in the Agent Harness Session UI stream,
// modeling sessions, turns, messages, governed tool calls, approval policies,
// sub-agent delegations, self-correction feedback, and live operational state.
type AgentEvent struct {
	Seq            int                  `json:"seq"`
	Type           string               `json:"type"` // session.started | turn.user | turn.assistant | tool.call | subagent.delegated | policy.feedback | tool.approval_requested | tool.approval_resolved | session.completed | session.blocked | session.failed
	TurnNo         int                  `json:"turn_no"`
	Timestamp      time.Time            `json:"timestamp"`
	AgentName      string               `json:"agent_name"`
	Role           string               `json:"role,omitempty"`
	Title          string               `json:"title"`
	Content        string               `json:"content,omitempty"`
	ToolName       string               `json:"tool_name,omitempty"`
	ToolCallID     string               `json:"tool_call_id,omitempty"`
	RiskTier       string               `json:"risk_tier,omitempty"`
	PolicyVerdict  string               `json:"policy_verdict,omitempty"`
	Status         string               `json:"status,omitempty"`
	IdempotencyKey string               `json:"idempotency_key,omitempty"`
	Args           json.RawMessage      `json:"args,omitempty"`
	Result         json.RawMessage      `json:"result,omitempty"`
	Tokens         int                  `json:"tokens,omitempty"`
	TaintLevel     string               `json:"taint_level,omitempty"`
	Escalation     *ledger.Escalation   `json:"escalation,omitempty"`
	SubAgent       *ledger.AgentSession `json:"subagent,omitempty"`
}

// SessionBundle is the complete payload rendered by the Agent Harness Session UI
// and pushed incrementally over Server-Sent Events (SSE).
type SessionBundle struct {
	Session     ledger.AgentSession      `json:"session"`
	Live        *workflow.AgentLiveState `json:"live,omitempty"`
	Events      []AgentEvent             `json:"events"`
	Children    []ledger.AgentSession    `json:"children"`
	Escalations []ledger.Escalation      `json:"escalations"`
	Usage       ledger.DailyUsage        `json:"usage"`
}

// FleetStreamSnapshot is pushed over SSE to keep the session tree sidebar live.
type FleetStreamSnapshot struct {
	TenantName  string                `json:"tenant_name"`
	Sessions    []ledger.AgentSession `json:"sessions"`
	OpenHITL    []ledger.Escalation   `json:"open_hitl"`
	Usage       ledger.DailyUsage     `json:"usage"`
	AutonomyCap domain.AutonomyConfig `json:"autonomy_policy"`
	ServerTime  time.Time             `json:"server_time"`
}

type parsedToolCall struct {
	ID   string          `json:"id"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

// BuildAgentEvents deterministically projects durable Postgres rows (agent_sessions,
// agent_turns, tool_executions, escalations, child sessions) into a structured
// AgentEvents stream in agent language for the Session UI.
func BuildAgentEvents(
	sess ledger.AgentSession,
	turns []ledger.AgentTurn,
	execs []ledger.ToolExecution,
	children []ledger.AgentSession,
	escalations []ledger.Escalation,
) []AgentEvent {
	events := make([]AgentEvent, 0, len(turns)+len(escalations)+4)
	seq := 0
	nextSeq := func() int {
		seq++
		return seq
	}

	// Map tool_executions by (turn_no:tool_call_id) and tool_call_id for O(1) enrichment.
	execByCall := make(map[string]ledger.ToolExecution, len(execs))
	execByTurnTool := make(map[string]ledger.ToolExecution, len(execs))
	for _, ex := range execs {
		if ex.ToolCallID != "" {
			execByCall[ex.ToolCallID] = ex
		}
		execByTurnTool[fmt.Sprintf("%d:%s", ex.TurnNo, ex.ToolName)] = ex
	}

	// Map child sessions by workflow_id for direct sub-agent linking.
	childByWF := make(map[string]ledger.AgentSession, len(children))
	for _, c := range children {
		childByWF[c.WorkflowID] = c
	}

	// Catalog for default risk tier metadata on read-only (Tier-0) tools that don't
	// write rows to tool_executions.
	cat := tools.Catalog()

	// 1. Session started event.
	events = append(events, AgentEvent{
		Seq:        nextSeq(),
		Type:       "session.started",
		TurnNo:     0,
		Timestamp:  sess.CreatedAt,
		AgentName:  sess.AgentName,
		Role:       sess.SenderRole,
		Title:      fmt.Sprintf("%s agent started", sess.AgentName),
		Content:    sess.Goal,
		Status:     sess.Status,
		TaintLevel: sess.TaintLevel,
	})

	// Track requested tool args from assistant turns so tool observations show
	// both input arguments and output results together cleanly.
	argsByCallID := make(map[string]json.RawMessage)
	seenUserGoal := false

	for _, t := range turns {
		switch t.Role {
		case "user":
			seenUserGoal = true
			events = append(events, AgentEvent{
				Seq:        nextSeq(),
				Type:       "turn.user",
				TurnNo:     t.TurnNo,
				Timestamp:  t.CreatedAt,
				AgentName:  sess.AgentName,
				Role:       "user",
				Title:      "Mission directive",
				Content:    t.Content,
				TaintLevel: sess.TaintLevel,
			})

		case "assistant":
			var calls []parsedToolCall
			if len(t.ToolCallsJSON) > 0 && string(t.ToolCallsJSON) != "[]" {
				_ = json.Unmarshal(t.ToolCallsJSON, &calls)
			}
			for _, c := range calls {
				if c.ID != "" && len(c.Args) > 0 {
					argsByCallID[c.ID] = c.Args
				}
			}
			// Only emit a separate assistant thought/message card when there is visible
			// prose or requested tool calls (skip empty stubs).
			title := fmt.Sprintf("Turn %d · Agent reasoning", t.TurnNo)
			if len(calls) > 0 {
				names := make([]string, 0, len(calls))
				for _, c := range calls {
					names = append(names, c.Name)
				}
				if strings.TrimSpace(t.Content) == "" {
					title = fmt.Sprintf("Turn %d · Planned %d tool call(s): %s", t.TurnNo, len(calls), strings.Join(names, ", "))
				} else {
					title = fmt.Sprintf("Turn %d · Thought + %d tool call(s)", t.TurnNo, len(calls))
				}
			} else if strings.TrimSpace(t.Content) != "" {
				title = fmt.Sprintf("Turn %d · Final response", t.TurnNo)
			}
			events = append(events, AgentEvent{
				Seq:       nextSeq(),
				Type:      "turn.assistant",
				TurnNo:    t.TurnNo,
				Timestamp: t.CreatedAt,
				AgentName: sess.AgentName,
				Role:      "assistant",
				Title:     title,
				Content:   t.Content,
				Args:      t.ToolCallsJSON,
				Tokens:    t.Tokens,
			})

		case "tool":
			ev := buildToolEvent(nextSeq(), sess, t, execByCall, execByTurnTool, argsByCallID, childByWF, cat)
			events = append(events, ev)
		}
	}

	// If no explicit user turn was recorded (e.g. session just started Turn 0), show goal.
	if !seenUserGoal && strings.TrimSpace(sess.Goal) != "" && len(turns) == 0 {
		events = append(events, AgentEvent{
			Seq:        nextSeq(),
			Type:       "turn.user",
			TurnNo:     0,
			Timestamp:  sess.CreatedAt,
			AgentName:  sess.AgentName,
			Role:       "user",
			Title:      "Mission directive",
			Content:    sess.Goal,
			TaintLevel: sess.TaintLevel,
		})
	}

	// Interleave HITL approval escalations chronologically by timestamp, attaching
	// each escalation to the turn that actually triggered it (not the session's
	// final turn count after later replanning turns).
	for i := range escalations {
		esc := escalations[i]
		evType := "tool.approval_requested"
		title := fmt.Sprintf("Approval requested · %s", esc.Kind)
		verdict := policy.VerdictNeedApproval
		status := esc.Status
		if esc.Status == "RESOLVED" {
			evType = "tool.approval_resolved"
			title = fmt.Sprintf("Owner %s · %s", strings.ToUpper(esc.Decision), esc.Kind)
		}
		escTurn := inferEscalationTurn(turns, esc.CreatedAt, sess.Turns)
		events = append(events, AgentEvent{
			Seq:           nextSeq(),
			Type:          evType,
			TurnNo:        escTurn,
			Timestamp:     esc.CreatedAt,
			AgentName:     sess.AgentName,
			Title:         title,
			Content:       esc.Question,
			RiskTier:      policy.Tier2HITL,
			PolicyVerdict: verdict,
			Status:        status,
			Escalation:    &esc,
		})
	}

	// Re-sort all events (keeping session.started first and preserving seq tie-break).
	if len(events) > 2 {
		sort.SliceStable(events[1:], func(i, j int) bool {
			a, b := events[1+i], events[1+j]
			if !a.Timestamp.Equal(b.Timestamp) {
				return a.Timestamp.Before(b.Timestamp)
			}
			return a.Seq < b.Seq
		})
		for i := range events {
			events[i].Seq = i + 1
		}
	}

	// Terminal state summary card (if session finished).
	switch sess.Status {
	case "COMPLETED":
		events = append(events, AgentEvent{
			Seq:       len(events) + 1,
			Type:      "session.completed",
			TurnNo:    sess.Turns,
			Timestamp: sess.UpdatedAt,
			AgentName: sess.AgentName,
			Title:     fmt.Sprintf("Completed in %d turns (%d writes, %d tokens)", sess.Turns, sess.WritesExecuted, sess.TotalTokens),
			Content:   sess.FinalSummary,
			Status:    "COMPLETED",
			Tokens:    sess.TotalTokens,
		})
	case "BLOCKED":
		events = append(events, AgentEvent{
			Seq:       len(events) + 1,
			Type:      "session.blocked",
			TurnNo:    sess.Turns,
			Timestamp: sess.UpdatedAt,
			AgentName: sess.AgentName,
			Title:     "Session halted by governance guardrail",
			Content:   sess.FinalSummary,
			Status:    "BLOCKED",
			Tokens:    sess.TotalTokens,
		})
	case "FAILED":
		events = append(events, AgentEvent{
			Seq:       len(events) + 1,
			Type:      "session.failed",
			TurnNo:    sess.Turns,
			Timestamp: sess.UpdatedAt,
			AgentName: sess.AgentName,
			Title:     "Session failed",
			Content:   sess.FinalSummary,
			Status:    "FAILED",
			Tokens:    sess.TotalTokens,
		})
	case "CANCELLED":
		events = append(events, AgentEvent{
			Seq:       len(events) + 1,
			Type:      "session.cancelled",
			TurnNo:    sess.Turns,
			Timestamp: sess.UpdatedAt,
			AgentName: sess.AgentName,
			Title:     "Session cancelled",
			Content:   sess.FinalSummary,
			Status:    "CANCELLED",
			Tokens:    sess.TotalTokens,
		})
	}

	return events
}

// inferEscalationTurn maps a HITL escalation back to the agent turn that
// triggered it (the latest turn recorded at or before escAt), rather than
// stamping it with the session's final turn count after subsequent replanning.
func inferEscalationTurn(turns []ledger.AgentTurn, escAt time.Time, fallback int) int {
	if len(turns) == 0 {
		return fallback
	}
	matched := -1
	for _, t := range turns {
		if t.TurnNo <= 0 {
			continue
		}
		if !t.CreatedAt.After(escAt) {
			if t.TurnNo > matched {
				matched = t.TurnNo
			}
		}
	}
	if matched > 0 {
		return matched
	}
	for _, t := range turns {
		if t.TurnNo > 0 {
			return t.TurnNo
		}
	}
	return fallback
}

func buildToolEvent(
	seq int,
	sess ledger.AgentSession,
	t ledger.AgentTurn,
	execByCall map[string]ledger.ToolExecution,
	execByTurnTool map[string]ledger.ToolExecution,
	argsByCallID map[string]json.RawMessage,
	childByWF map[string]ledger.AgentSession,
	cat map[string]tools.ToolDef,
) AgentEvent {
	ev := AgentEvent{
		Seq:        seq,
		Type:       "tool.call",
		TurnNo:     t.TurnNo,
		Timestamp:  t.CreatedAt,
		AgentName:  sess.AgentName,
		Role:       "tool",
		ToolName:   t.ToolName,
		ToolCallID: t.ToolCallID,
		Title:      fmt.Sprintf("Tool · %s", t.ToolName),
		Args:       argsByCallID[t.ToolCallID],
		TaintLevel: sess.TaintLevel,
	}

	if td, ok := cat[t.ToolName]; ok {
		ev.RiskTier = td.Meta.DefaultTier
	}
	if ex, ok := execByCall[t.ToolCallID]; ok {
		applyExecMeta(&ev, ex)
	} else if ex, ok := execByTurnTool[fmt.Sprintf("%d:%s", t.TurnNo, t.ToolName)]; ok {
		applyExecMeta(&ev, ex)
	}

	// Parse observation JSON to detect self-corrections, delegations, and status.
	var obs map[string]any
	if json.Unmarshal([]byte(t.Content), &obs) == nil {
		ev.Result = json.RawMessage(t.Content)
		if st, ok := obs["status"].(string); ok && ev.Status == "" {
			ev.Status = st
		}
		switch obs["status"] {
		case "DENY_REPLAN":
			ev.Type = "policy.feedback"
			ev.PolicyVerdict = policy.VerdictDenyReplan
			ev.Status = "DENIED"
			ev.Title = fmt.Sprintf("Policy self-correction · %s (%v)", t.ToolName, obs["error_code"])
			if msg, ok := obs["message"].(string); ok {
				ev.Content = msg
			}
		case "BLOCK_FATAL":
			ev.Type = "policy.feedback"
			ev.PolicyVerdict = policy.VerdictBlockFatal
			ev.Status = "BLOCKED"
			ev.Title = fmt.Sprintf("Policy hard block · %s (%v)", t.ToolName, obs["error_code"])
			if msg, ok := obs["message"].(string); ok {
				ev.Content = msg
			}
		case "OWNER_REJECTED":
			ev.Type = "policy.feedback"
			ev.PolicyVerdict = "OWNER_REJECTED"
			ev.Status = "REJECTED"
			ev.Title = fmt.Sprintf("Owner rejected · %s — agent replanning", t.ToolName)
			if note, ok := obs["owner_note"].(string); ok && note != "" {
				ev.Content = "Owner note: " + note
			}
		case "CONFLICT_STALE_STATE":
			ev.Type = "policy.feedback"
			ev.PolicyVerdict = "CAS_CONFLICT"
			ev.Status = "CONFLICT"
			ev.Title = fmt.Sprintf("CAS version conflict · %s — refreshing state", t.ToolName)
		}

		// Sub-agent delegation detection!
		if t.ToolName == "delegate_to_agent" {
			ev.Type = "subagent.delegated"
			if ev.PolicyVerdict == "" {
				ev.PolicyVerdict = policy.VerdictAllow
			}
			if childWF, ok := obs["workflow_id"].(string); ok {
				if c, found := childByWF[childWF]; found {
					cCopy := c
					ev.SubAgent = &cCopy
					ev.Title = fmt.Sprintf("Delegated to sub-agent · %s (%s)", c.AgentName, c.Status)
					ev.Status = c.Status
					ev.Content = c.FinalSummary
				} else if target, ok := obs["agent_name"].(string); ok {
					ev.Title = fmt.Sprintf("Delegated to sub-agent · %s", target)
				}
			}
		}
	} else {
		ev.Content = t.Content
	}

	if ev.PolicyVerdict == "" {
		ev.PolicyVerdict = policy.VerdictAllow
	}
	if ev.Status == "" {
		ev.Status = "EXECUTED"
	}
	if ev.RiskTier == "" {
		ev.RiskTier = policy.Tier0Read
	}
	return ev
}

func applyExecMeta(ev *AgentEvent, ex ledger.ToolExecution) {
	ev.RiskTier = ex.RiskTier
	ev.PolicyVerdict = ex.PolicyVerdict
	ev.Status = ex.Status
	ev.IdempotencyKey = ex.IdempotencyKey
	if len(ex.ArgsJSON) > 0 && string(ex.ArgsJSON) != "{}" {
		ev.Args = ex.ArgsJSON
	}
	if len(ex.ResultJSON) > 0 && string(ex.ResultJSON) != "{}" {
		ev.Result = ex.ResultJSON
	}
}

func (s *Server) buildSessionBundle(ctx context.Context, tenant, wfID string) (SessionBundle, error) {
	sess, err := s.Store.GetAgentSession(ctx, tenant, wfID)
	if err != nil {
		return SessionBundle{}, err
	}
	turns, err := s.Store.ListAgentTurnsRaw(ctx, tenant, wfID, 120)
	if err != nil {
		return SessionBundle{}, err
	}
	execs, _ := s.Store.ListToolExecutions(ctx, tenant, wfID, 80)
	children, _ := s.Store.ListChildAgentSessions(ctx, tenant, wfID)
	escalations, _ := s.Store.ListEscalationsByWorkflow(ctx, tenant, wfID)
	usage, _ := s.Store.GetDailyUsage(ctx, tenant)

	var livePtr *workflow.AgentLiveState
	if s.Temporal != nil {
		qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if v, qerr := s.Temporal.QueryWorkflow(qctx, wfID, "", workflow.QueryState); qerr == nil {
			var live workflow.AgentLiveState
			if v.Get(&live) == nil {
				livePtr = &live
			}
		}
		cancel()
	}

	events := BuildAgentEvents(sess, turns, execs, children, escalations)
	if children == nil {
		children = []ledger.AgentSession{}
	}
	if escalations == nil {
		escalations = []ledger.Escalation{}
	}

	return SessionBundle{
		Session:     sess,
		Live:        livePtr,
		Events:      events,
		Children:    children,
		Escalations: escalations,
		Usage:       usage,
	}, nil
}

// getAgentSessionEvents returns the structured AgentEvents snapshot for one session.
func (s *Server) getAgentSessionEvents(w http.ResponseWriter, r *http.Request) {
	bundle, err := s.buildSessionBundle(r.Context(), r.PathValue("tenant"), r.PathValue("id"))
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown agent session")
		return
	}
	if err != nil {
		slog.Error("build session events failed", "err", err)
		writeErr(w, 500, "failed to load agent events")
		return
	}
	writeJSON(w, 200, bundle)
}

// streamAgentSessionEvents streams live AgentEvents snapshots over Server-Sent Events (SSE).
func (s *Server) streamAgentSessionEvents(w http.ResponseWriter, r *http.Request) {
	if s.live != nil && s.streamSessionShared(w, r) {
		return
	}
	tenant, wfID := r.PathValue("tenant"), r.PathValue("id")
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{}) // disable server WriteTimeout for long-lived SSE stream

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, 500, "streaming unsupported")
		return
	}

	bundle, err := s.buildSessionBundle(r.Context(), tenant, wfID)
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown agent session")
		return
	}
	if err != nil {
		writeErr(w, 500, "failed to open agent event stream")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	lastHash := writeSSEJSON(w, flusher, "snapshot", bundle)

	pollTick := time.NewTicker(1 * time.Second)
	pingTick := time.NewTicker(15 * time.Second)
	defer pollTick.Stop()
	defer pingTick.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-pingTick.C:
			_, _ = fmt.Fprint(w, ": heartbeat\n\n")
			flusher.Flush()
		case <-pollTick.C:
			next, err := s.buildSessionBundle(r.Context(), tenant, wfID)
			if err != nil {
				continue
			}
			if h := hashPayload(next); h != lastHash {
				lastHash = writeSSEJSON(w, flusher, "snapshot", next)
			}
		}
	}
}

// streamFleetSessions streams the tenant's live agent session tree + open HITL queue over SSE.
func (s *Server) streamFleetSessions(w http.ResponseWriter, r *http.Request) {
	if s.live != nil && s.streamFleetShared(w, r) {
		return
	}
	tenant := r.PathValue("tenant")
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, 500, "streaming unsupported")
		return
	}

	snap, err := s.buildFleetSnapshot(r.Context(), tenant)
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown tenant")
		return
	}
	if err != nil {
		writeErr(w, 500, "failed to open fleet stream")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	writeSSEJSON(w, flusher, "fleet", snap)
	initCmp := snap
	initCmp.ServerTime = time.Time{}
	lastHash := hashPayload(initCmp)

	pollTick := time.NewTicker(1500 * time.Millisecond)
	pingTick := time.NewTicker(15 * time.Second)
	defer pollTick.Stop()
	defer pingTick.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-pingTick.C:
			_, _ = fmt.Fprint(w, ": heartbeat\n\n")
			flusher.Flush()
		case <-pollTick.C:
			next, err := s.buildFleetSnapshot(r.Context(), tenant)
			if err != nil {
				continue
			}
			// Compare excluding ServerTime so idle sessions don't spam events.
			cmp := next
			cmp.ServerTime = time.Time{}
			if h := hashPayload(cmp); h != lastHash {
				writeSSEJSON(w, flusher, "fleet", next)
				lastHash = h
			}
		}
	}
}

func (s *Server) buildFleetSnapshot(ctx context.Context, tenant string) (FleetStreamSnapshot, error) {
	t, err := s.Store.GetTenant(ctx, tenant)
	if err != nil {
		return FleetStreamSnapshot{}, err
	}
	sessions, err := s.Store.ListAgentSessions(ctx, tenant, 80)
	if err != nil {
		return FleetStreamSnapshot{}, err
	}
	openEsc, _ := s.Store.ListEscalations(ctx, tenant, true)
	usage, _ := s.Store.GetDailyUsage(ctx, tenant)
	if sessions == nil {
		sessions = []ledger.AgentSession{}
	}
	if openEsc == nil {
		openEsc = []ledger.Escalation{}
	}
	return FleetStreamSnapshot{
		TenantName:  t.Name,
		Sessions:    sessions,
		OpenHITL:    openEsc,
		Usage:       usage,
		AutonomyCap: t.Policy.EffectiveAutonomy(),
		ServerTime:  time.Now().UTC(),
	}, nil
}

// agentSpecs exposes the 5 autonomous agent personas, their tool-approval
// policy matrix, and the factory's live autonomy caps for the Session UI.
func (s *Server) agentSpecs(w http.ResponseWriter, r *http.Request) {
	tenant := r.PathValue("tenant")
	t, err := s.Store.GetTenant(r.Context(), tenant)
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown tenant")
		return
	}
	if err != nil {
		writeErr(w, 500, "failed to load tenant policy")
		return
	}
	autonomy := t.Policy.EffectiveAutonomy()
	specs := tools.Specs()
	cat := tools.Catalog()

	type toolPolicyView struct {
		Name          string `json:"name"`
		DefaultTier   string `json:"default_tier"`
		EffectiveTier string `json:"effective_tier"`
		Mutating      bool   `json:"mutating"`
		SensitiveSink bool   `json:"sensitive_sink"`
		Description   string `json:"description"`
	}
	type specView struct {
		Name            string           `json:"name"`
		Title           string           `json:"title"`
		DefaultMaxTurns int              `json:"default_max_turns"`
		CanDelegateTo   []string         `json:"can_delegate_to"`
		Tools           []toolPolicyView `json:"tools"`
	}

	order := []string{domain.AgentSupervisor, domain.AgentOps, domain.AgentProcurement, domain.AgentComms, domain.AgentFinance}
	out := make([]specView, 0, len(order))
	for _, name := range order {
		sp, ok := specs[name]
		if !ok {
			continue
		}
		tvs := make([]toolPolicyView, 0, len(sp.AllowedTools))
		for _, tn := range sp.AllowedTools {
			td, ok := cat[tn]
			if !ok {
				continue
			}
			eff := td.Meta.DefaultTier
			if ov, ok := autonomy.ToolTierOverrides[tn]; ok && ov != "" {
				eff = ov
			}
			tvs = append(tvs, toolPolicyView{
				Name:          td.Meta.Name,
				DefaultTier:   td.Meta.DefaultTier,
				EffectiveTier: eff,
				Mutating:      td.Meta.Mutating,
				SensitiveSink: td.Meta.SensitiveSink,
				Description:   td.Description,
			})
		}
		deleg := sp.CanDelegateTo
		if deleg == nil {
			deleg = []string{}
		}
		out = append(out, specView{
			Name:            sp.Name,
			Title:           sp.Title,
			DefaultMaxTurns: sp.DefaultMaxTurns,
			CanDelegateTo:   deleg,
			Tools:           tvs,
		})
	}
	usage, _ := s.Store.GetDailyUsage(r.Context(), tenant)
	writeJSON(w, 200, map[string]any{
		"tenant_name": t.Name,
		"autonomy":    autonomy,
		"usage":       usage,
		"specs":       out,
	})
}

func writeSSEJSON(w http.ResponseWriter, flusher http.Flusher, eventName string, payload any) string {
	b, _ := json.Marshal(payload)
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, b)
	flusher.Flush()
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

func hashPayload(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}
