package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/AryaMajumder38/sutr-os/internal/activities"
	"github.com/AryaMajumder38/sutr-os/internal/agent"
	"github.com/AryaMajumder38/sutr-os/internal/domain"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/policy"
	"github.com/AryaMajumder38/sutr-os/internal/tools"
)

// ManagerAgentWorkflowID is the deterministic workflow ID for a factory's
// persistent, always-on CompanyManagerAgent entity actor.
func ManagerAgentWorkflowID(tenantID string) string {
	return "agent:" + tenantID + ":manager:entity"
}

// AgentGoalEvent feeds a new goal or WhatsApp reply into a persistent entity agent.
type AgentGoalEvent struct {
	Goal       string `json:"goal"`
	SenderRole string `json:"sender_role"`
	TaintLevel string `json:"taint_level,omitempty"`
	ThreadID   string `json:"thread_id,omitempty"`
}

// AgentMissionInput starts one autonomous agent mission or persistent entity actor.
// Keep this struct compact (<50 KB); full turn history lives externally in Postgres.
type AgentMissionInput struct {
	TenantID         string              `json:"tenant_id"`
	AgentName        string              `json:"agent_name"` // manager | ops | procurement | comms | finance
	Goal             string              `json:"goal"`
	SenderRole       string              `json:"sender_role"`
	ThreadID         string              `json:"thread_id,omitempty"`
	TaintLevel       string              `json:"taint_level,omitempty"` // TRUSTED | UNTRUSTED_EXTERNAL
	ParentWorkflowID string              `json:"parent_workflow_id,omitempty"`
	DelegationDepth  int                 `json:"delegation_depth,omitempty"`
	Ancestors        []string            `json:"ancestors,omitempty"`
	MaxTurns         int                 `json:"max_turns,omitempty"`
	Persistent       bool                `json:"persistent,omitempty"`
	MaxGoalsPerRun   int                 `json:"max_goals_per_run,omitempty"` // ContinueAsNew rotation cap for tests/entities
	RunGeneration    int                 `json:"run_generation,omitempty"`
	RollingSummary   string              `json:"rolling_summary,omitempty"`
	LoopDetector     policy.LoopDetector `json:"loop_detector,omitempty"`
	PendingGoals     []AgentGoalEvent    `json:"pending_goals,omitempty"`
}

// AgentMissionResult is returned cleanly to callers or parent agents.
type AgentMissionResult struct {
	WorkflowID     string   `json:"workflow_id"`
	AgentName      string   `json:"agent_name"`
	Status         string   `json:"status"` // COMPLETED | BLOCKED | FAILED
	FinalAnswer    string   `json:"final_answer"`
	Turns          int      `json:"turns"`
	WritesExecuted int      `json:"writes_executed"`
	HITLApprovals  int      `json:"hitl_approvals"`
	TotalTokens    int      `json:"total_tokens"`
	Delegations    []string `json:"delegations,omitempty"`
	ToolsExecuted  []string `json:"tools_executed,omitempty"`
	BlockedTools   []string `json:"blocked_tools,omitempty"`
}

// AgentLiveState is queryable live via QueryState with zero history overhead.
type AgentLiveState struct {
	AgentName        string   `json:"agent_name"`
	Goal             string   `json:"goal"`
	Status           string   `json:"status"`
	Turn             int      `json:"turn"`
	WritesExecuted   int      `json:"writes_executed"`
	HITLApprovals    int      `json:"hitl_approvals"`
	TotalTokens      int      `json:"total_tokens"`
	WaitingOn        string   `json:"waiting_on,omitempty"`
	ToolsExecuted    []string `json:"tools_executed,omitempty"`
	BlockedTools     []string `json:"blocked_tools,omitempty"`
	Delegations      []string `json:"delegations,omitempty"`
	RunGeneration    int      `json:"run_generation"`
	UpdatesProcessed int      `json:"updates_processed"`
	timeline
}

// AutonomousAgentWorkflow is Sutr's durable ReAct Agent Runtime on Temporal.
//
// Key production guarantees:
//   - Think (ReasonOneTurn on sutr-llm) and Act (ExecuteGovernedTool on sutr-fleet)
//     are separate Temporal Activities so crashes never re-call the LLM or double-write.
//   - Every tool call passes through deterministic PolicyEngine (4 risk tiers,
//     CaMeL taint tracking, schema bounds, loop detection, delegation DAG checks).
//   - DENY_REPLAN, CAS CONFLICT_STALE_STATE, and Tier-2 OWNER_REJECTED responses
//     are fed BACK into the LLM's observations so the agent self-corrects cleanly.
//   - Persistent agents compact context to Postgres and rotate via race-free
//     ContinueAsNew (AllHandlersFinished -> ReceiveAsync drain -> zero yields).
func AutonomousAgentWorkflow(ctx workflow.Context, in AgentMissionInput) (AgentMissionResult, error) {
	if in.AgentName == "" {
		in.AgentName = domain.AgentSupervisor
	}
	if in.TaintLevel == "" {
		in.TaintLevel = policy.TaintTrusted
	}
	wfID := workflow.GetInfo(ctx).WorkflowExecution.ID
	if in.ThreadID == "" {
		in.ThreadID = wfID
	}

	ctx = withTenantPriority(withActivityDefaults(ctx), in.TenantID, 3)

	st := &AgentLiveState{
		AgentName:     in.AgentName,
		Goal:          in.Goal,
		Status:        "RUNNING",
		RunGeneration: in.RunGeneration,
	}
	if err := workflow.SetQueryHandler(ctx, QueryState, func() (*AgentLiveState, error) { return st, nil }); err != nil {
		return AgentMissionResult{}, err
	}

	// Channels + synchronous validated Update handler for persistent entity agents.
	goalSigCh := workflow.GetSignalChannel(ctx, SignalAgentGoal)
	goalUpdCh := workflow.NewBufferedChannel(ctx, 16)
	_ = workflow.SetUpdateHandlerWithOptions(
		ctx,
		UpdateAgentGoal,
		func(uctx workflow.Context, ev AgentGoalEvent) (string, error) {
			st.UpdatesProcessed++
			goalUpdCh.SendAsync(ev)
			return "accepted", nil
		},
		workflow.UpdateHandlerOptions{
			Validator: func(ev AgentGoalEvent) error {
				if strings.TrimSpace(ev.Goal) == "" {
					return errors.New("goal must not be empty")
				}
				if strings.TrimSpace(ev.SenderRole) == "" {
					return errors.New("sender_role is required")
				}
				return nil
			},
		},
	)

	// Build initial goal queue (carried-over pending goals + initial goal).
	queue := slices.Clone(in.PendingGoals)
	if strings.TrimSpace(in.Goal) != "" {
		queue = append(queue, AgentGoalEvent{
			Goal:       in.Goal,
			SenderRole: in.SenderRole,
			TaintLevel: in.TaintLevel,
			ThreadID:   in.ThreadID,
		})
	}

	var lastResult AgentMissionResult
	goalsDone := 0
	rollingSummary := in.RollingSummary
	loopDet := in.LoopDetector

	for {
		for len(queue) > 0 {
			ev := queue[0]
			queue = queue[1:]
			if ev.TaintLevel == "" {
				ev.TaintLevel = in.TaintLevel
			}
			if ev.ThreadID == "" {
				ev.ThreadID = in.ThreadID
			}
			if ev.SenderRole == "" {
				ev.SenderRole = in.SenderRole
			}

			// DDQ Finding #8: scope LoopDetector per goal so a persistent entity
			// workflow never trips the loop breaker across separate unrelated goals.
			goalLoopDet := policy.LoopDetector{WindowSize: loopDet.WindowSize}
			res, err := runAutonomousMission(ctx, wfID, in, ev, goalsDone, rollingSummary, &goalLoopDet, st)
			if err != nil {
				return AgentMissionResult{}, err
			}
			lastResult = res
			goalsDone++
			if !in.Persistent {
				return lastResult, nil
			}
		}

		if !in.Persistent {
			return lastResult, nil
		}

		// Rotate before Temporal's 50k event / 50MB history / 2,000-Update hard caps.
		if shouldRotateAgent(ctx, st, goalsDone, in.MaxGoalsPerRun) {
			var compacted string
			if err := workflow.ExecuteActivity(ctx, acts.CompactAgentMemory, activities.CompactMemoryInput{
				TenantID:       in.TenantID,
				WorkflowID:     wfID,
				AgentName:      in.AgentName,
				PriorSummary:   rollingSummary,
				CompletedGoals: goalsDone,
			}).Get(ctx, &compacted); err == nil && compacted != "" {
				rollingSummary = compacted
			}

			// CRITICAL Temporal SDK rule: wait for in-flight Update handlers, then
			// drain EVERY channel via ReceiveAsync with ZERO yields before ContinueAsNew.
			if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
				return AgentMissionResult{}, err
			}
			var carry []AgentGoalEvent
			for {
				var g AgentGoalEvent
				if !goalUpdCh.ReceiveAsync(&g) {
					break
				}
				carry = append(carry, g)
			}
			for {
				var g AgentGoalEvent
				if !goalSigCh.ReceiveAsync(&g) {
					break
				}
				carry = append(carry, g)
			}
			next := in
			next.Goal = ""
			next.RunGeneration++
			next.RollingSummary = rollingSummary
			next.LoopDetector = loopDet
			next.PendingGoals = carry
			return AgentMissionResult{}, workflow.NewContinueAsNewError(ctx, AutonomousAgentWorkflow, next)
		}

		// Durable zero-CPU sleep until the next goal Update, Signal, or cancellation.
		st.Status = "IDLE"
		var nextGoal AgentGoalEvent
		got := false
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(goalUpdCh, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &nextGoal); got = true })
		sel.AddReceive(goalSigCh, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &nextGoal); got = true })
		sel.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
		sel.Select(ctx)
		if !got || ctx.Err() != nil {
			return lastResult, ctx.Err()
		}
		queue = append(queue, nextGoal)
	}
}

func runAutonomousMission(
	ctx workflow.Context,
	wfID string,
	in AgentMissionInput,
	ev AgentGoalEvent,
	goalIdx int,
	rollingSummary string,
	loopDet *policy.LoopDetector,
	st *AgentLiveState,
) (AgentMissionResult, error) {
	st.Goal = ev.Goal
	st.Status = "RUNNING"
	st.add(ctx, in.AgentName, "Mission started: %s", ev.Goal)

	// 1. Hydrate fresh authoritative Postgres state + masked recent turns.
	var loaded activities.LoadedContext
	if err := workflow.ExecuteActivity(ctx, acts.LoadAgentContext, activities.LoadContextInput{
		TenantID:         in.TenantID,
		WorkflowID:       wfID,
		AgentName:        in.AgentName,
		Goal:             ev.Goal,
		SenderRole:       ev.SenderRole,
		ThreadID:         ev.ThreadID,
		ParentWorkflowID: in.ParentWorkflowID,
		DelegationDepth:  in.DelegationDepth,
		TaintLevel:       ev.TaintLevel,
		RollingSummary:   rollingSummary,
		KeepFullTurns:    4,
	}).Get(ctx, &loaded); err != nil {
		return AgentMissionResult{}, err
	}

	autonomy := loaded.Policy.EffectiveAutonomy()
	maxTurns := in.MaxTurns
	if maxTurns <= 0 {
		if spec, ok := tools.GetSpec(in.AgentName); ok && spec.DefaultMaxTurns > 0 {
			maxTurns = spec.DefaultMaxTurns
		} else {
			maxTurns = autonomy.MaxTurnsPerMission
		}
	}
	if maxTurns > 12 {
		maxTurns = 12
	}

	messages := loaded.Messages
	if len(messages) == 0 || messages[len(messages)-1].Role != "user" || messages[len(messages)-1].Content != ev.Goal {
		messages = append(messages, agent.Message{Role: "user", Content: ev.Goal})
	}

	var (
		promptToks, compToks, totalToks int
		writesExecuted, hitlApprovals   int
		consecutiveDenials              int
		toolsExecuted, blockedTools     []string
		delegations                     []string
		finalAnswer                     string
		finalStatus                     = "COMPLETED"
	)

	const maxToolsPerTurn = tools.MaxToolCallsPerTurn

	for turn := 1; turn <= maxTurns; turn++ {
		if ctx.Err() != nil {
			return AgentMissionResult{}, ctx.Err()
		}
		st.Turn = turn

		// 2. THINK: Strictly ONE LLM call on the rate-limited sutr-llm queue.
		// Temporal caches this TurnResponse + exact tool_call_ids in Event History.
		var resp agent.TurnResponse
		if err := workflow.ExecuteActivity(withLLMOptions(ctx, in.TenantID), acts.ReasonOneTurn, activities.ReasonOneTurnInput{
			TenantID:      in.TenantID,
			WorkflowID:    wfID,
			AgentName:     in.AgentName,
			Goal:          ev.Goal,
			ContextPrompt: loaded.ContextPrompt,
			Messages:      trimWorkingMessages(messages, 24),
			TurnNo:        turn,
			MaxTokens:     2048,
		}).Get(ctx, &resp); err != nil {
			st.Status = "FAILED"
			_ = saveSession(ctx, ledger.AgentSession{
				WorkflowID: wfID, TenantID: in.TenantID, AgentName: in.AgentName, Goal: ev.Goal,
				SenderRole: ev.SenderRole, ThreadID: ev.ThreadID, ParentWorkflowID: in.ParentWorkflowID,
				DelegationDepth: in.DelegationDepth, TaintLevel: ev.TaintLevel, Status: "FAILED",
				Turns: turn, PromptTokens: promptToks, CompletionTokens: compToks, TotalTokens: totalToks,
				WritesExecuted: writesExecuted, HITLApprovals: hitlApprovals, RollingSummary: rollingSummary,
				FinalSummary: "LLM turn failed: " + err.Error(),
			})
			return AgentMissionResult{}, err
		}

		promptToks += resp.Usage.PromptTokens
		compToks += resp.Usage.CompletionTokens
		totalToks += resp.Usage.TotalTokens
		st.TotalTokens += resp.Usage.TotalTokens

		messages = append(messages, agent.Message{
			Role:      "assistant",
			Content:   resp.Content,
			ToolCalls: resp.ToolCalls,
		})

		// No tool calls -> agent reached its conclusion.
		if len(resp.ToolCalls) == 0 {
			finalAnswer = resp.Content
			if strings.TrimSpace(finalAnswer) == "" {
				finalAnswer = "Mission completed."
			}
			break
		}

		// 3. ACT: Iterate tool calls in exact deterministic slice order (NEVER a Go map!).
		halted := false
		for idx, tc := range resp.ToolCalls {
			if idx >= maxToolsPerTurn {
				obs := `{"status":"DENY_REPLAN","error_code":"TOO_MANY_TOOLS","message":"Max 4 tool calls per turn exceeded; continue on next turn."}`
				messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: obs})
				continue
			}

			fp := policy.CanonicalArgsHash(tc.Name, tc.Args)
			// DDQ Finding #12: scope idempotency key across RunGeneration, goalIdx,
			// call index, and canonical args hash so omitted tool_call_ids never collide.
			idemKey := policy.DeterministicGoalIdemKey(wfID, in.RunGeneration, goalIdx, turn, idx, tc.ID, fp)

			// 3a. Loop Detector (identical repeats & A->B->A->B oscillation).
			_, loopAct := loopDet.Observe(fp)
			if loopAct == policy.LoopTripBreaker {
				obs := `{"status":"LOOP_BREAKER_TRIPPED","message":"Repeated or oscillating identical tool calls detected. Stop retrying this call and either choose a different strategy, escalate_to_owner, or return your final summary."}`
				messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: obs})
				_ = recordObs(ctx, in.TenantID, wfID, turn, tc.ID, tc.Name, obs, "[loop breaker tripped]", false, in.AgentName, ev.SenderRole)
				st.add(ctx, in.AgentName, "Loop breaker tripped on %s", tc.Name)
				finalStatus = "BLOCKED"
				finalAnswer = fmt.Sprintf("Loop breaker halted repeated tool calls on %s after %d turns.", tc.Name, turn)
				halted = true
				break
			}

			// 3b. Deterministic Policy Decision Point (Schema + RBAC + CaMeL Taint + Budget + Domain Caps).
			var verdict policy.Verdict
			if err := workflow.ExecuteActivity(ctx, acts.EvaluateToolPolicy, tools.EvalInput{
				TenantID:        in.TenantID,
				AgentName:       in.AgentName,
				SenderRole:      ev.SenderRole,
				TaintLevel:      ev.TaintLevel,
				ToolName:        tc.Name,
				Args:            tc.Args,
				DelegationDepth: in.DelegationDepth,
				Ancestors:       in.Ancestors,
			}).Get(ctx, &verdict); err != nil {
				return AgentMissionResult{}, err
			}

			switch verdict.Decision {
			case policy.VerdictBlockFatal:
				blockedTools = append(blockedTools, tc.Name)
				st.BlockedTools = append(st.BlockedTools, tc.Name)
				raw, _ := json.Marshal(map[string]any{
					"status":     "BLOCK_FATAL",
					"error_code": verdict.ErrorCode,
					"message":    verdict.Message,
				})
				obs := string(raw)
				messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: obs})
				_ = recordObsDenial(ctx, in.TenantID, wfID, turn, tc.ID, tc.Name, obs, fmt.Sprintf("[BLOCKED %s: %s]", tc.Name, verdict.ErrorCode), true, in.AgentName, ev.SenderRole, idemKey, verdict.EffectiveTier, verdict.Decision, tc.Args)
				st.add(ctx, in.AgentName, "BLOCKED %s (%s)", tc.Name, verdict.ErrorCode)
				finalStatus = "BLOCKED"
				finalAnswer = fmt.Sprintf("Blocked %s: %s", tc.Name, verdict.Message)
				halted = true

			case policy.VerdictDenyReplan:
				consecutiveDenials++
				blockedTools = append(blockedTools, tc.Name)
				st.BlockedTools = append(st.BlockedTools, tc.Name)
				raw, _ := json.Marshal(map[string]any{
					"status":        "DENY_REPLAN",
					"error_code":    verdict.ErrorCode,
					"message":       verdict.Message,
					"constraints":   verdict.Constraints,
					"suggested_fix": verdict.SuggestedFix,
				})
				obs := string(raw)
				messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: obs})
				_ = recordObsDenial(ctx, in.TenantID, wfID, turn, tc.ID, tc.Name, obs, fmt.Sprintf("[DENY_REPLAN %s: %s]", tc.Name, verdict.ErrorCode), false, in.AgentName, ev.SenderRole, idemKey, verdict.EffectiveTier, verdict.Decision, tc.Args)
				st.add(ctx, in.AgentName, "Policy self-correction on %s (%s)", tc.Name, verdict.ErrorCode)
				if consecutiveDenials >= autonomy.MaxConsecutiveDenials {
					finalStatus = "BLOCKED"
					finalAnswer = fmt.Sprintf("Halted after %d consecutive policy denials (last: %s).", consecutiveDenials, verdict.Message)
					halted = true
				}

			case policy.VerdictNeedApproval:
				consecutiveDenials = 0
				st.Status = "WAITING_HITL"
				_ = saveSession(ctx, ledger.AgentSession{
					WorkflowID: wfID, TenantID: in.TenantID, AgentName: in.AgentName, Goal: ev.Goal,
					SenderRole: ev.SenderRole, ThreadID: ev.ThreadID, ParentWorkflowID: in.ParentWorkflowID,
					DelegationDepth: in.DelegationDepth, TaintLevel: ev.TaintLevel, Status: "WAITING_HITL",
					Turns: turn, PromptTokens: promptToks, CompletionTokens: compToks, TotalTokens: totalToks,
					WritesExecuted: writesExecuted, HITLApprovals: hitlApprovals, RollingSummary: rollingSummary,
				})
				opts := verdict.ApprovalOptions
				if len(opts) == 0 {
					opts = []string{domain.DecisionApprove, domain.DecisionReject}
				}
				q := verdict.ApprovalQuestion
				if q == "" {
					q = fmt.Sprintf("Agent %s requests approval for %s. Approve?", in.AgentName, tc.Name)
				}
				dec, err := askOwner(ctx, loaded.Policy, activities.EscalateInput{
					TenantID: in.TenantID, Agent: in.AgentName, Kind: "agent_tool_approval",
					Question: q, Options: opts, Context: map[string]any{"tool": tc.Name, "args": tc.Args, "constraints": verdict.Constraints},
					DedupeKey: "hitl:" + idemKey,
				}, &st.WaitingOn)
				if err != nil {
					if ctx.Err() != nil && workflow.GetVersion(ctx, "agent-hitl-cancel-persist", workflow.DefaultVersion, 1) >= 1 {
						st.Status = "CANCELLED"
						dctx, _ := workflow.NewDisconnectedContext(ctx)
						_ = saveSession(dctx, ledger.AgentSession{
							WorkflowID: wfID, TenantID: in.TenantID, AgentName: in.AgentName, Goal: ev.Goal,
							SenderRole: ev.SenderRole, ThreadID: ev.ThreadID, ParentWorkflowID: in.ParentWorkflowID,
							DelegationDepth: in.DelegationDepth, TaintLevel: ev.TaintLevel, Status: "CANCELLED",
							Turns: turn, PromptTokens: promptToks, CompletionTokens: compToks, TotalTokens: totalToks,
							WritesExecuted: writesExecuted, HITLApprovals: hitlApprovals, RollingSummary: rollingSummary,
							FinalSummary: "Cancelled while awaiting owner approval (superseded by live floor update).",
						})
					}
					return AgentMissionResult{}, err
				}
				st.Status = "RUNNING"

				if dec.Decision != domain.DecisionApprove {
					// Feed owner rejection + feedback BACK into LLM so agent replans gracefully!
					raw, _ := json.Marshal(map[string]any{
						"status":     "OWNER_REJECTED",
						"decision":   dec.Decision,
						"owner_note": dec.Note,
						"message":    "The factory owner rejected this action. Read owner_note carefully and propose or execute a compliant alternative.",
					})
					obs := string(raw)
					messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: obs})
					_ = recordObs(ctx, in.TenantID, wfID, turn, tc.ID, tc.Name, obs, "[owner rejected "+tc.Name+"]", false, in.AgentName, ev.SenderRole)
					st.add(ctx, in.AgentName, "Owner rejected %s (%s) — replanning", tc.Name, dec.Note)
					continue
				}

				hitlApprovals++
				st.HITLApprovals++
				var execOut tools.ExecOutput
				if err := workflow.ExecuteActivity(ctx, acts.ExecuteGovernedTool, tools.ExecInput{
					TenantID: in.TenantID, WorkflowID: wfID, ThreadID: ev.ThreadID,
					AgentName: in.AgentName, TurnNo: turn, ToolCallID: tc.ID, ToolName: tc.Name,
					RiskTier: verdict.EffectiveTier, PolicyVerdict: verdict.Decision,
					IdempotencyKey: idemKey, TaintLevel: ev.TaintLevel, Args: tc.Args, EscalationID: dec.EscalationID,
				}).Get(ctx, &execOut); err != nil {
					return AgentMissionResult{}, err
				}
				if execOut.TaintElevated && ev.TaintLevel != policy.TaintUntrustedExternal {
					ev.TaintLevel = policy.TaintUntrustedExternal
					st.add(ctx, in.AgentName, "CaMeL taint elevated to UNTRUSTED_EXTERNAL after reading untrusted data")
				}
				if execOut.WriteMutated {
					writesExecuted++
					st.WritesExecuted++
				}
				toolsExecuted = append(toolsExecuted, tc.Name)
				st.ToolsExecuted = append(st.ToolsExecuted, tc.Name)
				obs := marshalObs(execOut, loopAct)
				messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: obs})
				st.add(ctx, in.AgentName, "Owner approved -> executed %s (%s)", tc.Name, execOut.Status)

			case policy.VerdictAllow:
				consecutiveDenials = 0
				switch tc.Name {
				case "delegate_to_agent":
					target := strings.ToLower(strings.TrimSpace(strFromMap(tc.Args, "target_agent")))
					objective := strFromMap(tc.Args, "objective")
					boundaries := strFromMap(tc.Args, "boundaries")
					expected := strFromMap(tc.Args, "expected_output")
					childGoal := fmt.Sprintf("Objective: %s\nBoundaries: %s\nExpected Output: %s", objective, boundaries, expected)

					childWfID := fmt.Sprintf("agent:%s:%s:%s", in.TenantID, target, idemKey[5:min(len(idemKey), 19)])
					postAgentMsg(ctx, activities.AgentMessageInput{
						TenantID: in.TenantID, ThreadID: ev.ThreadID, FromAgent: in.AgentName, ToAgent: target,
						Topic: "delegation", Body: childGoal, DedupeKey: "del-req:" + idemKey,
					})
					cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: childWfID})
					var childRes AgentMissionResult
					if err := workflow.ExecuteChildWorkflow(cctx, AutonomousAgentWorkflow, AgentMissionInput{
						TenantID:         in.TenantID,
						AgentName:        target,
						Goal:             childGoal,
						SenderRole:       ev.SenderRole,
						ThreadID:         ev.ThreadID,
						TaintLevel:       ev.TaintLevel, // propagate CaMeL taint downward so delegation can NEVER launder untrusted input!
						ParentWorkflowID: wfID,
						DelegationDepth:  in.DelegationDepth + 1,
						Ancestors:        append(slices.Clone(in.Ancestors), in.AgentName),
					}).Get(ctx, &childRes); err != nil {
						raw, _ := json.Marshal(map[string]any{"status": "DELEGATION_FAILED", "error": err.Error()})
						messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: string(raw)})
						continue
					}
					delegations = append(delegations, target+":"+childWfID)
					st.Delegations = append(st.Delegations, target)
					toolsExecuted = append(toolsExecuted, "delegate:"+target)
					st.ToolsExecuted = append(st.ToolsExecuted, "delegate:"+target)
					writesExecuted += childRes.WritesExecuted
					st.WritesExecuted += childRes.WritesExecuted
					totalToks += childRes.TotalTokens
					st.TotalTokens += childRes.TotalTokens
					postAgentMsg(ctx, activities.AgentMessageInput{
						TenantID: in.TenantID, ThreadID: ev.ThreadID, FromAgent: target, ToAgent: in.AgentName,
						Topic: "delegation_result", Body: childRes.FinalAnswer, DedupeKey: "del-res:" + idemKey,
					})
					raw, _ := json.Marshal(childRes)
					messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: string(raw)})
					_ = recordObs(ctx, in.TenantID, wfID, turn, tc.ID, tc.Name, string(raw), fmt.Sprintf("[delegated to %s -> %s]", target, childRes.Status), false, in.AgentName, ev.SenderRole)
					st.add(ctx, in.AgentName, "Delegated to %s (%s, %d writes)", target, childRes.Status, childRes.WritesExecuted)

				case "escalate_to_owner":
					q := strFromMap(tc.Args, "question")
					opts := strSliceFromMap(tc.Args, "options")
					if len(opts) == 0 {
						opts = []string{domain.DecisionApprove, domain.DecisionReject}
					}
					st.Status = "WAITING_HITL"
					if workflow.GetVersion(ctx, "agent-escalate-persist-hitl", workflow.DefaultVersion, 1) >= 1 {
						_ = saveSession(ctx, ledger.AgentSession{
							WorkflowID: wfID, TenantID: in.TenantID, AgentName: in.AgentName, Goal: ev.Goal,
							SenderRole: ev.SenderRole, ThreadID: ev.ThreadID, ParentWorkflowID: in.ParentWorkflowID,
							DelegationDepth: in.DelegationDepth, TaintLevel: ev.TaintLevel, Status: "WAITING_HITL",
							Turns: turn, PromptTokens: promptToks, CompletionTokens: compToks, TotalTokens: totalToks,
							WritesExecuted: writesExecuted, HITLApprovals: hitlApprovals, RollingSummary: rollingSummary,
						})
					}
					dec, err := askOwner(ctx, loaded.Policy, activities.EscalateInput{
						TenantID: in.TenantID, Agent: in.AgentName, Kind: "agent_escalation",
						Question: q, Options: opts, DedupeKey: "agent-esc:" + idemKey,
					}, &st.WaitingOn)
					if err != nil {
						if ctx.Err() != nil && workflow.GetVersion(ctx, "agent-hitl-cancel-persist", workflow.DefaultVersion, 1) >= 1 {
							st.Status = "CANCELLED"
							dctx, _ := workflow.NewDisconnectedContext(ctx)
							_ = saveSession(dctx, ledger.AgentSession{
								WorkflowID: wfID, TenantID: in.TenantID, AgentName: in.AgentName, Goal: ev.Goal,
								SenderRole: ev.SenderRole, ThreadID: ev.ThreadID, ParentWorkflowID: in.ParentWorkflowID,
								DelegationDepth: in.DelegationDepth, TaintLevel: ev.TaintLevel, Status: "CANCELLED",
								Turns: turn, PromptTokens: promptToks, CompletionTokens: compToks, TotalTokens: totalToks,
								WritesExecuted: writesExecuted, HITLApprovals: hitlApprovals, RollingSummary: rollingSummary,
								FinalSummary: "Cancelled while awaiting owner decision (superseded by live floor update).",
							})
						}
						return AgentMissionResult{}, err
					}
					st.Status = "RUNNING"
					hitlApprovals++
					st.HITLApprovals++
					raw, _ := json.Marshal(dec)
					messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: string(raw)})
					_ = recordObs(ctx, in.TenantID, wfID, turn, tc.ID, tc.Name, string(raw), "[owner replied: "+dec.Decision+"]", false, in.AgentName, ev.SenderRole)

				default:
					var execOut tools.ExecOutput
					if err := workflow.ExecuteActivity(ctx, acts.ExecuteGovernedTool, tools.ExecInput{
						TenantID: in.TenantID, WorkflowID: wfID, ThreadID: ev.ThreadID,
						AgentName: in.AgentName, TurnNo: turn, ToolCallID: tc.ID, ToolName: tc.Name,
						RiskTier: verdict.EffectiveTier, PolicyVerdict: verdict.Decision,
						IdempotencyKey: idemKey, TaintLevel: ev.TaintLevel, Args: tc.Args,
					}).Get(ctx, &execOut); err != nil {
						return AgentMissionResult{}, err
					}
					if execOut.TaintElevated && ev.TaintLevel != policy.TaintUntrustedExternal {
						ev.TaintLevel = policy.TaintUntrustedExternal
						st.add(ctx, in.AgentName, "CaMeL taint elevated to UNTRUSTED_EXTERNAL after reading untrusted data")
					}
					if execOut.WriteMutated {
						writesExecuted++
						st.WritesExecuted++
					}
					toolsExecuted = append(toolsExecuted, tc.Name)
					st.ToolsExecuted = append(st.ToolsExecuted, tc.Name)
					obs := marshalObs(execOut, loopAct)
					messages = append(messages, agent.Message{Role: "tool", ToolCallID: tc.ID, ToolName: tc.Name, Content: obs})
					st.add(ctx, in.AgentName, "Executed %s (%s)", tc.Name, execOut.Status)
				}
			}

			if halted {
				break
			}
		}
		if halted {
			break
		}
	}

	if finalAnswer == "" {
		finalAnswer = fmt.Sprintf("Agent %s reached max turns (%d) with %d writes executed.", in.AgentName, maxTurns, writesExecuted)
	}
	st.Status = finalStatus

	_ = saveSession(ctx, ledger.AgentSession{
		WorkflowID: wfID, TenantID: in.TenantID, AgentName: in.AgentName, Goal: ev.Goal,
		SenderRole: ev.SenderRole, ThreadID: ev.ThreadID, ParentWorkflowID: in.ParentWorkflowID,
		DelegationDepth: in.DelegationDepth, TaintLevel: ev.TaintLevel, Status: finalStatus,
		Turns: st.Turn, PromptTokens: promptToks, CompletionTokens: compToks, TotalTokens: totalToks,
		WritesExecuted: writesExecuted, HITLApprovals: hitlApprovals, RollingSummary: rollingSummary,
		FinalSummary: finalAnswer,
	})

	return AgentMissionResult{
		WorkflowID:     wfID,
		AgentName:      in.AgentName,
		Status:         finalStatus,
		FinalAnswer:    finalAnswer,
		Turns:          st.Turn,
		WritesExecuted: writesExecuted,
		HITLApprovals:  hitlApprovals,
		TotalTokens:    totalToks,
		Delegations:    delegations,
		ToolsExecuted:  toolsExecuted,
		BlockedTools:   blockedTools,
	}, nil
}

func shouldRotateAgent(ctx workflow.Context, st *AgentLiveState, goalsDone, maxGoals int) bool {
	info := workflow.GetInfo(ctx)
	if info.GetContinueAsNewSuggested() || info.GetCurrentHistoryLength() >= 4000 ||
		info.GetCurrentHistorySize() >= 8*1024*1024 || st.UpdatesProcessed >= 1000 {
		return true
	}
	return maxGoals > 0 && goalsDone >= maxGoals
}

func trimWorkingMessages(msgs []agent.Message, keep int) []agent.Message {
	if len(msgs) <= keep {
		return msgs
	}
	return msgs[len(msgs)-keep:]
}

func marshalObs(out tools.ExecOutput, loopAct string) string {
	b, _ := json.Marshal(out)
	if loopAct == policy.LoopWarnReplan {
		return fmt.Sprintf(`{"warning":"You called this exact tool with identical arguments before. Do not repeat it again; move forward or try a new approach.","tool_output":%s}`, string(b))
	}
	return string(b)
}

func recordObs(ctx workflow.Context, tenantID, wfID string, turn int, tcID, toolName, content, stub string, sec bool, agentName, role string) error {
	return workflow.ExecuteActivity(ctx, acts.RecordAgentTurn, activities.RecordAgentTurnInput{
		TenantID: tenantID, WorkflowID: wfID, TurnNo: turn, Role: "tool",
		Content: content, ToolCallID: tcID, ToolName: toolName, SummaryStub: stub,
		SecurityLog: sec, AgentName: agentName, SenderRole: role,
	}).Get(ctx, nil)
}

func recordObsDenial(ctx workflow.Context, tenantID, wfID string, turn int, tcID, toolName, content, stub string, sec bool, agentName, role, idemKey, riskTier, verdict string, args map[string]any) error {
	return workflow.ExecuteActivity(ctx, acts.RecordAgentTurn, activities.RecordAgentTurnInput{
		TenantID: tenantID, WorkflowID: wfID, TurnNo: turn, Role: "tool",
		Content: content, ToolCallID: tcID, ToolName: toolName, SummaryStub: stub,
		SecurityLog: sec, AgentName: agentName, SenderRole: role,
		IdempotencyKey: idemKey, RiskTier: riskTier, PolicyVerdict: verdict, Args: args,
	}).Get(ctx, nil)
}

func saveSession(ctx workflow.Context, sess ledger.AgentSession) error {
	return workflow.ExecuteActivity(ctx, acts.UpdateAgentSession, sess).Get(ctx, nil)
}

func strFromMap(m map[string]any, k string) string {
	s, _ := m[k].(string)
	return s
}

func strSliceFromMap(m map[string]any, k string) []string {
	raw, ok := m[k].([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, x := range raw {
		if s, ok := x.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out
}
