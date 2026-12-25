package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/domain"
	"github.com/AryaMajumder38/sutr-os/internal/ledger"
)

// LiveOrchestrationSnapshot unifies operational factory state, autonomous agent
// sessions, governed tool executions, inter-agent messages, shared context, and
// daily governance budgets into one coherent SSE frame for the /live stage.
type LiveOrchestrationSnapshot struct {
	Dashboard      ledger.Dashboard       `json:"dashboard"`
	Sessions       []ledger.AgentSession  `json:"sessions"`
	ToolExecutions []ledger.ToolExecution `json:"tool_executions"`
	Usage          ledger.DailyUsage      `json:"usage"`
	AutonomyPolicy domain.AutonomyConfig  `json:"autonomy_policy"`
	ServerTime     time.Time              `json:"server_time"`
}

func (s *Server) buildLiveOrchestrationSnapshot(ctx context.Context, tenant string) (LiveOrchestrationSnapshot, error) {
	if s.Store == nil {
		return LiveOrchestrationSnapshot{}, ledger.ErrNotFound
	}
	dash, err := s.Store.Dashboard(ctx, tenant)
	if err != nil {
		return LiveOrchestrationSnapshot{}, err
	}
	sessions, _ := s.Store.ListAgentSessions(ctx, tenant, 40)
	if sessions == nil {
		sessions = []ledger.AgentSession{}
	}
	execs, _ := s.Store.ListToolExecutions(ctx, tenant, "", 40)
	if execs == nil {
		execs = []ledger.ToolExecution{}
	}
	usage, _ := s.Store.GetDailyUsage(ctx, tenant)
	return LiveOrchestrationSnapshot{
		Dashboard:      dash,
		Sessions:       sessions,
		ToolExecutions: execs,
		Usage:          usage,
		AutonomyPolicy: dash.Tenant.Policy.EffectiveAutonomy(),
		ServerTime:     time.Now().UTC(),
	}, nil
}

// getLiveSnapshot returns a single JSON snapshot for initial hydration or fallback.
func (s *Server) getLiveSnapshot(w http.ResponseWriter, r *http.Request) {
	if s.live != nil && s.liveSnapshotCached(w, r) {
		return
	}
	snap, err := s.buildLiveOrchestrationSnapshot(r.Context(), r.PathValue("tenant"))
	if errors.Is(err, ledger.ErrNotFound) {
		s.live.oldPathFailed(r.PathValue("tenant"))
		writeErr(w, 404, "unknown tenant")
		return
	}
	if err != nil {
		s.live.oldPathFailed(r.PathValue("tenant"))
		writeErr(w, 500, "failed to load live orchestration snapshot")
		return
	}
	writeJSON(w, 200, snap)
}

// streamLiveOrchestration pushes deduplicated live orchestration snapshots over SSE.
func (s *Server) streamLiveOrchestration(w http.ResponseWriter, r *http.Request) {
	if s.live != nil && s.streamLiveShared(w, r) {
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

	snap, err := s.buildLiveOrchestrationSnapshot(r.Context(), tenant)
	if errors.Is(err, ledger.ErrNotFound) {
		writeErr(w, 404, "unknown tenant")
		return
	}
	if err != nil {
		writeErr(w, 500, "failed to open live orchestration stream")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	writeSSEJSON(w, flusher, "orchestration", snap)
	cmp := snap
	cmp.ServerTime = time.Time{}
	lastHash := hashPayload(cmp)

	pollTick := time.NewTicker(1200 * time.Millisecond)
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
			next, err := s.buildLiveOrchestrationSnapshot(r.Context(), tenant)
			if err != nil {
				continue
			}
			nextCmp := next
			nextCmp.ServerTime = time.Time{}
			if h := hashPayload(nextCmp); h != lastHash {
				writeSSEJSON(w, flusher, "orchestration", next)
				lastHash = h
			}
		}
	}
}
