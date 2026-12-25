package api

import (
	"context"
	"time"

	"github.com/AryaMajumder38/sutr-os/internal/ledger"
	"github.com/AryaMajumder38/sutr-os/internal/workflow"
)

// Builders for the Sider-backed live path. They read exactly what today's
// builders read (buildLiveOrchestrationSnapshot, buildFleetSnapshot,
// buildSessionBundle, which stay untouched for the old path), but report
// complete=false when a secondary query failed instead of silently using
// empty data. Incomplete results are still sent to viewers (as today) and are
// never stored in the read cache.

// liveBuilders are the data sources of the live path. Tests replace them.
type liveBuilders struct {
	live        func(ctx context.Context, tenant string) (LiveOrchestrationSnapshot, bool, error)
	fleet       func(ctx context.Context, tenant string) (FleetStreamSnapshot, bool, error)
	sessionPG   func(ctx context.Context, tenant, wfID string) (sessionPGPart, bool, error)
	sessionLive func(ctx context.Context, wfID string) *workflow.AgentLiveState
}

func (s *Server) defaultLiveBuilders() liveBuilders {
	return liveBuilders{
		live:        s.buildLiveSnapshotChecked,
		fleet:       s.buildFleetSnapshotChecked,
		sessionPG:   s.buildSessionPGChecked,
		sessionLive: s.querySessionLive,
	}
}

func (s *Server) buildLiveSnapshotChecked(ctx context.Context, tenant string) (LiveOrchestrationSnapshot, bool, error) {
	if s.Store == nil {
		return LiveOrchestrationSnapshot{}, false, ledger.ErrNotFound
	}
	complete := true
	dash, err := s.Store.Dashboard(ctx, tenant)
	if err != nil {
		return LiveOrchestrationSnapshot{}, false, err
	}
	sessions, err := s.Store.ListAgentSessions(ctx, tenant, 40)
	if err != nil {
		complete = false
	}
	if sessions == nil {
		sessions = []ledger.AgentSession{}
	}
	execs, err := s.Store.ListToolExecutions(ctx, tenant, "", 40)
	if err != nil {
		complete = false
	}
	if execs == nil {
		execs = []ledger.ToolExecution{}
	}
	usage, err := s.Store.GetDailyUsage(ctx, tenant)
	if err != nil {
		complete = false
	}
	return LiveOrchestrationSnapshot{
		Dashboard:      dash,
		Sessions:       sessions,
		ToolExecutions: execs,
		Usage:          usage,
		AutonomyPolicy: dash.Tenant.Policy.EffectiveAutonomy(),
		ServerTime:     time.Now().UTC(),
	}, complete, nil
}

func (s *Server) buildFleetSnapshotChecked(ctx context.Context, tenant string) (FleetStreamSnapshot, bool, error) {
	if s.Store == nil {
		return FleetStreamSnapshot{}, false, ledger.ErrNotFound
	}
	complete := true
	t, err := s.Store.GetTenant(ctx, tenant)
	if err != nil {
		return FleetStreamSnapshot{}, false, err
	}
	sessions, err := s.Store.ListAgentSessions(ctx, tenant, 80)
	if err != nil {
		return FleetStreamSnapshot{}, false, err
	}
	openEsc, err := s.Store.ListEscalations(ctx, tenant, true)
	if err != nil {
		complete = false
	}
	usage, err := s.Store.GetDailyUsage(ctx, tenant)
	if err != nil {
		complete = false
	}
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
	}, complete, nil
}

// sessionPGPart is the Postgres half of a SessionBundle.
type sessionPGPart struct {
	Session     ledger.AgentSession
	Events      []AgentEvent
	Children    []ledger.AgentSession
	Escalations []ledger.Escalation
	Usage       ledger.DailyUsage
}

func (s *Server) buildSessionPGChecked(ctx context.Context, tenant, wfID string) (sessionPGPart, bool, error) {
	if s.Store == nil {
		return sessionPGPart{}, false, ledger.ErrNotFound
	}
	complete := true
	sess, err := s.Store.GetAgentSession(ctx, tenant, wfID)
	if err != nil {
		return sessionPGPart{}, false, err
	}
	turns, err := s.Store.ListAgentTurnsRaw(ctx, tenant, wfID, 120)
	if err != nil {
		return sessionPGPart{}, false, err
	}
	execs, err := s.Store.ListToolExecutions(ctx, tenant, wfID, 80)
	if err != nil {
		complete = false
	}
	children, err := s.Store.ListChildAgentSessions(ctx, tenant, wfID)
	if err != nil {
		complete = false
	}
	escalations, err := s.Store.ListEscalationsByWorkflow(ctx, tenant, wfID)
	if err != nil {
		complete = false
	}
	usage, err := s.Store.GetDailyUsage(ctx, tenant)
	if err != nil {
		complete = false
	}
	events := BuildAgentEvents(sess, turns, execs, children, escalations)
	if children == nil {
		children = []ledger.AgentSession{}
	}
	if escalations == nil {
		escalations = []ledger.Escalation{}
	}
	return sessionPGPart{Session: sess, Events: events, Children: children, Escalations: escalations, Usage: usage}, complete, nil
}

// querySessionLive is the Temporal half of a SessionBundle, as today: a 2 s
// query whose failure leaves Live unset.
func (s *Server) querySessionLive(ctx context.Context, wfID string) *workflow.AgentLiveState {
	if s.Temporal == nil {
		return nil
	}
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	v, err := s.Temporal.QueryWorkflow(qctx, wfID, "", workflow.QueryState)
	if err != nil {
		return nil
	}
	var live workflow.AgentLiveState
	if v.Get(&live) != nil {
		return nil
	}
	return &live
}

func (p sessionPGPart) bundle(live *workflow.AgentLiveState) SessionBundle {
	return SessionBundle{
		Session:     p.Session,
		Live:        live,
		Events:      p.Events,
		Children:    p.Children,
		Escalations: p.Escalations,
		Usage:       p.Usage,
	}
}

// normUsage normalises the volatile usage.day for hashing only: with no usage
// row today GetDailyUsage returns Day: time.Now(), which would make every
// build look new. Frames keep the real value.
func normUsage(u ledger.DailyUsage) ledger.DailyUsage {
	if !u.Day.IsZero() {
		y, m, d := u.Day.Date()
		u.Day = time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	}
	return u
}

func liveSnapshotHash(snap LiveOrchestrationSnapshot) string {
	snap.ServerTime = time.Time{}
	snap.Usage = normUsage(snap.Usage)
	return hashPayload(snap)
}

func fleetSnapshotHash(snap FleetStreamSnapshot) string {
	snap.ServerTime = time.Time{}
	snap.Usage = normUsage(snap.Usage)
	return hashPayload(snap)
}

func sessionBundleHash(b SessionBundle) string {
	b.Usage = normUsage(b.Usage)
	return hashPayload(b)
}
