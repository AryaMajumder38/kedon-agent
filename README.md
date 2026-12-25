# sutr-os

A long-running, crash-proof autonomous agentic operating system built in **Go + Temporal + PostgreSQL** for garment manufacturing factories.

Instead of wrapping an LLM around REST endpoints, `sutr-os` separates **probabilistic reasoning & unstructured I/O** (5 autonomous multi-turn ReAct agents reading Hinglish WhatsApp messages, triaging floor disruptions, and coordinating recovery) from **deterministic execution** (pure-Go business rules, a 4-tier Policy Decision Point, an append-only PostgreSQL ledger, and durable Temporal workflows). Agents run orders end-to-end across **Company Manager, Production Ops, Procurement, Comms Negotiator, and Finance Controller** — interrupting the factory owner *only* when policy requires a human tap.

---

## Why `sutr-os` Is Different From Typical Agent Frameworks

Most agent demos (LangGraph, CrewAI, n8n, or bare OpenAI tool-calling loops) work well for short single-request chats — and fail hard in physical manufacturing where orders span **weeks**, money moves **irreversibly**, karigars text messy Hinglish over **untrusted WhatsApp**, and **hundreds of factories** share one platform.

| Production Failure Mode | Typical Agent Framework (LangGraph / CrewAI / n8n) | How `sutr-os` Solves It (Verified in Code) |
|---|---|---|
| **Process crashes mid-payout or mid-turn** | In-memory agent loop restarts, re-calls the LLM, or double-pays a vendor on retry | **Split Think/Act durability:** `ReasonOneTurn` (`sutr-llm`) and `ExecuteGovernedTool` (`sutr-fleet`) are separate Temporal activities (`internal/workflow/agent_loop.go`). `ReservePayment` writes `PENDING` + `UNIQUE(tenant_id, lot_id, stage)` *before* hitting the bank, and `ExecuteTransfer` + `MarkPaid` run in `NewDisconnectedContext` (`internal/workflow/payment_dispatch.go`). |
| **Multi-week physical waits & late arrivals** | Cron polling tables, zombie workers, or stuck human-approval queues | **Zero-goroutine Temporal timers + preemption:** `LotWorkflow` sleeps durably across days, chases karigars, spawns `ops` recovery, and races `opsFut` against `SignalLotReturn` — immediately cancelling stale escalations (`CancelEscalation`) when goods actually arrive (`internal/workflow/lot.go`). |
| **LLM hallucinations & unauthorized writes** | Model computes rupee totals directly or writes straight to DB; retries repeat the same bad call | **4-Tier Policy Sandbox + CAS Self-Correction:** Every tool passes `internal/policy` (`T0_READ`, `T1_AUTO_WRITE`, `T2_HITL`, `T3_PROHIBITED`) + `expected_version` CAS (`split_lot_cas`, `reassign_lot_cas`). Policy/CAS denials return structured `DENY_REPLAN` / `CONFLICT_STALE_STATE` JSON so the LLM adapts on Turn $N+1$; `llm.Validate` caps ungrounded numbers before state changes. |
| **Indirect prompt injection over WhatsApp** | External user text tricks a tool-calling agent (or a delegated sub-agent) into issuing POs or payouts | **DeepMind CaMeL Taint Propagation:** Inbound WhatsApp sessions start as `UNTRUSTED_EXTERNAL`, propagate taint downward across `delegate_to_agent` AND onto `shared_context` / `agent_memories` (stopping 2-hop taint laundering), and hard-block financial/PO/order sinks (`internal/policy/engine.go`). |
| **Owner says "No" to a risky agent action** | Workflow aborts or needs manual restart from scratch | **Durable Mid-Loop HITL Replanning:** Actions exceeding policy caps (e.g., PO > `₹50,000` or daily auto-spend > `₹1,00,000`) pause durably via synchronous validated Temporal Updates (`UpdateOwnerDecision`). Clicking **Reject & Replan** with a note (*"Too expensive, order 150m instead"*) feeds the note back into the live LLM turn so it autonomously replans and executes a compliant PO. |
| **Concurrent warehouse stock oversell** | Two agents read `400m` available simultaneously and promise the same roll to two buyers | **Row-locked reservations + Saga compensation:** `ReserveStock` takes a ~2ms `SELECT ... FOR UPDATE` row lock on `(tenant_id, sku)` with append-only `stock_movements`; cancelled pre-consume orders run `ReleaseStock` Saga compensation (and refuse release post-`CONSUME`). |
| **Scaling from 1 factory to 500+ factories** | Hardcoded workflow graphs per customer; noisy tenant starves everyone else | **Policy-as-Data + Isolation:** Per-factory stages, SLAs, shrinkage tolerances, rework caps, and spend limits live in `tenants.policy` (JSONB, snapshotted per order). Postgres enforces `FORCE ROW LEVEL SECURITY` (`sutr_app` `NOBYPASSRLS`); Temporal enforces dual queues (`sutr-fleet` vs. rate-limited `sutr-llm`), Poller Autoscaling, and per-tenant `FairnessKey`. |

### How One Durable Autonomous Agent Turn Executes (`AutonomousAgentWorkflow`)

```text
  Owner Directive / Hinglish WhatsApp / Proactive Temporal Schedule
                               │
                               ▼
       ┌───────────────────────────────────────────────┐
       │   AutonomousAgentWorkflow (Temporal Durable)  │
       │   • Externalized agent_turns (masked history) │
       │   • SHA-256 loop detector + circuit breakers  │
       │   • CaMeL taint label (TRUSTED / UNTRUSTED)   │
       └──────┬──────────────────────────────────┬─────┘
              │ 1. THINK (sutr-llm queue)       │ 3. ACT (sutr-fleet queue)
              ▼                                  ▼
     ┌─────────────────┐               ┌────────────────────────┐
     │  ReasonOneTurn  │               │  EvaluateToolPolicy    │
     │  (rate-limited, │──tool calls──▶│  (4-tier PDP + CaMeL   │
     │   cached in     │               │   + daily spend cap)   │
     │   event history)│               └─────┬──────┬──────┬────┘
     └─────────────────┘                     │      │      │
            ▲                      DENY_REPLAN   T2_HITL  ALLOW
            │                                │      │      │
            │  structured feedback ◀─────────┘      │      ▼
            │  (agent self-corrects                 │  ExecuteGovernedTool
            │   on Turn N+1!)                       │  (idempotent tool_executions,
            │                                       │   CAS version locks, child
            │  owner note on Reject & Replan ◀──────┘   delegate_to_agent DAG)
            └───────────────────────────(synchronous UpdateOwnerDecision)
```

---

## 60-Second Live Demo (with Real Crash Recovery & 4 Live UIs)

### Option A — Zero local dependencies (Docker only — no Go, Node, Postgres, or Temporal needed)
```bash
# Clean stack (Postgres + Temporal + Go API + Worker + Next.js :3000 UI) ready for your own data:
docker compose --profile full up --build -d

# Or full animated demo with black-box Hinglish simulator:
# docker compose --profile demo up --build

# Optional: add Sider v2.2 so live views are pushed on each commit instead of polled
# (opt-in profile; api/worker start and work the same without it, see docs/SIDER.md):
# export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)" SUTR_SIDER_ADDR=sider:4000
# docker compose --profile full --profile sider up --build -d
```

### Option B — Local Go + Node + Docker Postgres/Temporal (with live chaos crash demo)
Prerequisites: **Go 1.24+**, **Node 22+** (optional, for the Next.js `:3000` UI), and **Docker**.

```bash
make demo
# In a second terminal (optional Next.js editorial UI):
make web
```

Then open:
- **Live Editorial UI (Next.js 15 + React Flow + SSE):** `http://127.0.0.1:3000`
- **Agent Harness Session UI (Live SSE, Turns, Tier-2 HITL, Tool Policies & Sub-Agents):** `http://127.0.0.1:8080/agents`
- **Go Embedded Live Stage (Zero-Node Constellation):** `http://127.0.0.1:8080/live`
- **Owner Fleet Console:** `http://127.0.0.1:8080/`
- **Temporal Web UI:** `http://127.0.0.1:8233`

### What happens in the demo
`make demo` seeds a Jaipur kurta factory (**Aarav Apparel**, 1 factory day compressed to 6s), places a 200-kurta order for **Sohan Exports**, and launches a black-box karigar/buyer simulator (`cmd/sim`) speaking Hinglish over the public inbox webhook:

1. **Autonomous Order Intake & Planning:** Sales/Order agent prices and schedules the order (`dyeing → stitching → embroidery → finishing → dispatch`). People agent assigns lots by quality and free capacity — automatically skipping **Bablu** (high rework rate) in favor of **Rafiq** and **Salma**.
2. **💥 Live Chaos Crash During Payout:** When **Maa Tara Dyeing** returns dyed fabric (with normal shrinkage inside the 3% allowance), the Finance agent transfers ₹12,008 and **kills the Go worker (`os.Exit(137)`) before PostgreSQL records `PAID`**. A replacement worker starts automatically, Temporal retries the activity with the saved `idempotency_key`, the bank replays the original UTR without moving money twice, and the ledger closes cleanly.
3. **Duplicate Dye-Lot Bill Blocked:** Moments later, Maa Tara Dyeing sends a second bill for the same dye lot (`challan 2241, ₹12,160`). PostgreSQL's `UNIQUE (tenant_id, lot_id, stage)` rejects it and logs a `DUPLICATE_BILL` leak finding.
4. **Rejects, Short Returns & Autonomous Chasing:**
   - **Salma** returns 2 rejected kurtas (`2 kharab`) → job-work for rejects is withheld and flagged.
   - **Imran** returns 4 kurtas short (`baaki baad mein`) → Work-order agent waits out the durable SLA timer, sends 2 automated WhatsApp reminders, then taps the owner to extend or `close_short`.
   - **Nasreen** sends a vague message (`92 ke aas paas`) → low confidence triggers a one-tap owner confirmation before touching the ledger.
5. **Dispatch, Invoice & P&L Close:** Dispatch agent enforces the shortfall QC gate, ships the order, waits for buyer delivery confirmation, raises the invoice, and Accounts closes the order P&L with `payments_made == bank_transfers`.

---

## Architecture

```text
  Hinglish WhatsApp / Challan             Owner Console (:8080)
              │                                    │
              ▼                                    ▼
      POST /v1/tenants/{t}/inbox          POST .../escalations/{id}/resolve
              │                                    │
              ▼                                    │ (Temporal Signal)
     ┌────────────────┐                            ▼
     │ InboxWorkflow  │── LLM extract + ──▶ ┌──────────────────────┐
     │ (deduped by ID)│   hallucination     │    OrderWorkflow     │
     └────────────────┘   guard             │  (runs factory's     │
                                            │   Policy.Stages)     │
                                            └──┬────────────────┬──┘
                             fan-out per lot   │                │ after final stage
                                               ▼                ▼
                                       ┌──────────────┐  ┌──────────────────┐
                                       │ LotWorkflow  │  │ DispatchWorkflow │
                                       │ SLA timers,  │  │ QC gate, ship,   │
                                       │ chases,      │  │ POD wait, invoice│
                                       │ reconciliation  └──────────────────┘
                                       └──────┬───────┘
                                              ▼
                                       ┌──────────────────┐
                                       │ PaymentWorkflow  │
                                       │ Reserve → Bank   │
                                       │ (idempotency key)│
                                       └────────┬─────────┘
                                                │
                         ┌──────────────────────┴──────────────────────┐
                         ▼                                             ▼
            PostgreSQL Factory Ledger                       Bank Payout Gateway
          • Append-only material_movements                 • Idempotent transfers
            (DB trigger forbids UPDATE/DELETE)               (same key = same UTR)
          • UNIQUE(tenant_id, lot_id, stage) payments
          • tenant_id + Policy JSONB on every factory
```

**Live views and the optional Sider bus.** The SSE streams (`/live-stream`, `/agent-stream`,
`/agent-sessions/{id}/stream`), `/live-snapshot` and `/dashboard` read Postgres. Without Sider each
open stream polls on its own timer (1–1.5 s). With `SUTR_SIDER_ADDR` set, the ledger store publishes
an id-only change hint (`sutr:changed:<tenant>`) after each commit; each API process keeps one
shared feed per tenant (and per agent session) that rebuilds when a hint arrives and at least every
5 s while hints flow (session feeds also re-query Temporal every second; a failed or incomplete
build is retried at the old poll interval), and a short-lived (2 s) per-tenant read cache serves `/live-snapshot` and
`/dashboard`. Each API process invalidates that cache for its own writes before the write returns,
so a read right after a write on the same process never sees the old state. When a limit is set (`SUTR_RATE_*_PER_MIN`, off by default), Sider
also holds fixed-window per-tenant rate counters for `/ask`, `/manage`, `/agents/run`, `/agents/manager/goal`
and verified `/inbox` calls. Postgres and Temporal stay the source of truth: no snapshot or PII goes
into Sider, nothing about money, stock, approvals or budgets depends on it, and while Sider is down,
slow or failing, streams poll at the old interval and `/live-snapshot` and `/dashboard` run their
pre-Sider handlers. One limit: if only the worker cannot reach Sider, the API cannot tell, and
changes the worker makes show up as much as 5 s late (the safety interval) instead of at once.
Details: [docs/SIDER.md](./docs/SIDER.md).

### Core Engineering Guarantees

| Problem | How `sutr-os` solves it |
|---|---|
| **Durable Autonomous Multi-Agent Runtime** | `AutonomousAgentWorkflow` (`internal/workflow/agent_loop.go`) hosts 5 real LLM-driven ReAct agents (**Company Manager**, **Production Ops**, **Procurement**, **Comms Negotiator**, **Finance Controller**). Think (`ReasonOneTurn` on `sutr-llm`) and Act (`ExecuteGovernedTool` on `sutr-fleet`) are separate Temporal Activities so crashes never re-call the LLM or double-write. Externalized turns (`agent_turns`) apply Anthropic/Manus observation masking while persistent entity agents rotate via race-free `ContinueAsNew` (`AllHandlersFinished` → `ReceiveAsync` drain). |
| **4-Tier Policy Sandbox, CAS & CaMeL Taint** | Every tool call passes `internal/policy` before touching state: **Tier 0 Read**, **Tier 1 Auto-Write** (idempotent `tool_executions` + optimistic concurrency `expected_version` CAS on `reassign_lot_cas` / `split_lot_cas` / `publish_shared_context_cas`), **Tier 2 Durable HITL Pause** (`UpdateOwnerDecision`, feeding rejections back to the LLM to replan!), and **Tier 3 Prohibited**. Policy/CAS rejections return structured `DENY_REPLAN` / `CONFLICT_STALE_STATE` JSON so agents self-correct on Turn $N+1$. External WhatsApp messages carry DeepMind CaMeL `UNTRUSTED_EXTERNAL` taint labels persisted onto `shared_context` and `agent_memories` (preventing 2-hop taint laundering into trusted sessions) and hard-blocking financial/PO/order sinks even across delegations. |
| **Loop Detection, Circuit Breakers & Budgets** | Per-goal sliding-window SHA-256 `(tool, canonical_args)` loop fingerprinting stops identical repeat & `A→B→A→B` spirals without blocking subsequent goals; per-tool circuit breakers (`CLOSED`/`OPEN`/`HALF_OPEN`) protect against upstream outages; delegation depth (`<=3`) & ancestor-cycle checks enforce a strict DAG; `tenant_usage_daily` enforces both per-tenant daily token caps and `DailyAutoSpendLimitPaise` (default ₹1,00,000/day, promoting over-budget writes to Tier 2 HITL). |
| **LLM arithmetic & hallucinations** | LLMs never calculate money or mutate state directly. `internal/llm.Validate` verifies every extracted lot code, quantity, and rupee amount appears as an exact token (stripping lot/challan IDs first so `M0051` never validates `51`) — capping confidence on anything ungrounded (including invented `rejected_units`) so the owner is asked first. Inbound lot returns and delivery confirmations also verify sender phone/name against the assigned karigar or buyer (forcing owner confirmation on mismatches). Harness verifiers check every `₹` amount against live Postgres snapshots and force deterministic fallback on any blocked tool attempt. |
| **Double-paying a vendor on crash or retry** | `ReservePayment` writes `PENDING` to Postgres **before** calling the bank. A partial unique index `UNIQUE (tenant_id, lot_id, stage) WHERE status <> 'REJECTED'` blocks concurrent races and duplicate bills (and `propose_vendor_payout` is blocked on open lots so premature proposals cannot occupy the slot); `ExecuteTransfer` + `MarkPaid` run in a `NewDisconnectedContext` so mid-payout order cancellation cannot orphan `PENDING` transfers; a Postgres trigger forbids SQL tampering of settled `PAID` rows. |
| **Concurrent fabric overselling & cancellations** | `ReserveStock` acquires a ~2ms row-level `SELECT ... FOR UPDATE` lock on the single `(tenant_id, sku)` row and records an append-only `stock_movements` entry. If an order cancels or fails before production starts, a Temporal Saga compensation (`ReleaseStock` in `NewDisconnectedContext`) returns the meters — and locks the SKU row to refuse release if a `CONSUME` movement already exists (zero phantom stock). Mid-production cancellations close open `ISSUED`/`LATE` lots and mark bound agent sessions `CANCELLED`. |
| **Silent fabric leakage / register tampering** | `material_movements`, `stock_movements`, `agent_events`, `agent_messages`, `harness_runs`, `agent_turns`, and `mockbank.transfers` are strictly append-only (Postgres triggers forbid `UPDATE`, `DELETE`, and `TRUNCATE`). Split lots record append-only `TRANSFER_OUT` movements so `lot_balances` conserves issued units across parent and child lots. |
| **Dual task queues, fairness & autoscaling** | `cmd/worker` runs two isolated Temporal workers: `sutr-fleet` (deterministic workflows, ledger, priority-1 payouts) and `sutr-llm` (rate-limited LLM activities via `TaskQueueActivitiesPerSecond` + 25s heartbeats), both with SDK v1.53 **Poller Autoscaling** and per-tenant `temporal.Priority{FairnessKey, PriorityKey}` so one noisy factory never starves 499 others. Verified race-free with `go test -race`. |
| **Synchronous validated Temporal Updates** | Owner taps (`POST /escalations/{id}/resolve`) and live karigar reassignments use Temporal's synchronous validated Updates (`UpdateOwnerDecision`, `UpdateReassignLot`) so stale/duplicate taps are rejected atomically before writing workflow history (zero TOCTOU split-brain). |
| **Zero-trust security & payload encryption** | Optional client-side **AES-256-GCM `PayloadCodec`** (`SUTR_ENCRYPTION_KEY`) encrypts all Temporal payloads before they leave the worker/API + enforces a 1.5 MB Claim-Check guardrail. HTTP edge enforces 1 MiB body caps, `Content-Security-Policy` headers on consoles, scoped server-bound `SUTR_AUTH_TOKENS` (`token:tenantUUID:role`) / `SUTR_REQUIRE_AUTH`, WhatsApp `X-Hub-Signature-256` HMAC (`SUTR_WEBHOOK_SECRET`), loopback-only Docker port bindings (`127.0.0.1`), and **fail-closed RBAC** (server-bound token roles override request body `sender_role`; missing roles return 403). |
| **Company Manager Orchestrator & Shared Context Bus** | `internal/manager` + `FactorySupervisorWorkflow` act as an end-to-end Company Manager across Sales, Fabric, Purchase (`PurchaseWorkflow`), People, Work-Orders, Finance, Dispatch, and Accounts. Every agent publishes live facts to `shared_context` (blackboard) and communicates via append-only `agent_messages` + Temporal Signals (`low_stock → PurchaseWorkflow`, `duplicate_bill → vendor_risk`, live `UpdateReassignLot`, `SignalSplitLot`). Serve directives & queries via `POST /manage`. |
| **Intent-Scoped Agent Harnesses** | `internal/harness` wraps the engine in dedicated per-intent harnesses (`quote_capacity`, `leak_finance_audit`, `production_plan`, `stock_warehouse`) served via `POST /ask` — enforcing fail-closed sender-role RBAC, XML-delimited context hydration, least-privilege read-only tool allowlists (defeating indirect prompt injection), deterministic numeric verification, token usage accounting, and append-only `harness_runs` telemetry. |
| **Bounded LLM Agent Loops** | `internal/agent` runs a capped (`MaxSteps = 5`, `MaxTokens = 768`, `MaxToolsPerStep = 4`) **think → read-only tool call → propose** loop inside Temporal activities with per-step heartbeats for Exception Triage and Hinglish Comms. Tools are strictly read-only; deterministic Go validates every proposal against `Policy`. |
| **Multi-Year Entity Workflows & `ContinueAsNew`** | `FactorySupervisorWorkflow` (`supervisor:<tenant>`) runs permanently for each factory. When approaching Temporal's history limit, it drains all buffered signals via `ReceiveAsync` into `PendingSignals` and calls `NewContinueAsNewError` — compacting the log with zero dropped signals. |
| **Proactive Temporal Schedules** | `internal/schedule` registers 4 durable Temporal Schedules per factory (`Overlap=SKIP`, `Asia/Kolkata`, staggered jitter to avoid thundering herds): morning owner standup, fabric stock watchdog, weekly karigar quality review, and overdue buyer invoice chase. |
| **Long-Term Episodic Memory & Safe Deploys** | `agent_memories` stores deduplicated entity facts over months/years (tagged with CaMeL `taint_level` and fed into Triage & Comms prompts). Workflow changes are gated behind `workflow.GetVersion` and verified with `worker.NewWorkflowReplayer()` CI tests. |
| **Scaling from 1 factory to 500+** | Every table has tenant-leading composite indexes, `FORCE ROW LEVEL SECURITY`, and a dedicated non-superuser `sutr_app` (`NOBYPASSRLS`) role with fail-closed `tenant_isolation_app` policies enforced via `Store.InTenantTx` (`SET LOCAL app.tenant_id`, safe for PgBouncer transaction pooling). Each factory's stages, SLAs, shrinkage tolerances, auto-pay limits, and confidence floor live in `tenants.policy` (snapshotted into `OrderWorkflow` at start). *Note: local `docker-compose.yml` runs Temporal's dev SQLite server (see `DDQ_REPORT.md` #13) and simulated bank/WhatsApp transports; production multi-factory scale requires Temporal Server backed by Postgres/Cassandra and live RazorpayX + Meta Cloud API adapters.* |

---

## Optional: Enable Hosted LLM & Production Security Flags

By default, the inbox runs an offline Hinglish rule extractor (`internal/llm/extractor.go`) so the demo runs with zero API keys. Optional production toggles:

```bash
# Anthropic Claude (native Messages API via the official Go SDK, structured outputs for extraction).
# Setting ANTHROPIC_API_KEY (or CLAUDE_API_KEY) is enough: it defaults to claude-haiku-5-5.
export ANTHROPIC_API_KEY="your-key"
export SUTR_LLM_MODEL="claude-haiku-5-5"   # optional: or claude-sonnet-5-5 | claude-opus-5-5
export SUTR_LLM_EFFORT="medium"            # optional: low | medium | high | xhigh | max (extraction defaults to low)

# Any other OpenAI-compatible LLM (Gemini, OpenAI GPT-4.1/GPT-5/o3, DeepSeek, OpenRouter, Groq)
# Automatically adapts max_completion_tokens for GPT-5+/o1/o3/o4. A claude-* model or an
# anthropic.com base URL selects the native provider (override with SUTR_LLM_PROVIDER=openai).
export SUTR_LLM_API_KEY="your-key"
export SUTR_LLM_BASE_URL="https://generativelanguage.googleapis.com/v1beta/openai" # or https://api.openai.com/v1 | https://api.deepseek.com/v1 | https://openrouter.ai/api/v1
export SUTR_LLM_MODEL="gemini-2.5-flash" # or gpt-5-mini | gpt-4.1-mini | deepseek-chat

# With a live LLM key, demo tenants run their proactive loops on the daily cron.
# Opt back in to 45-90s demo intervals (spends tokens continuously):
export SUTR_DEMO_SCHEDULES="true"

# The API binds 127.0.0.1:8080 by default. Binding beyond loopback without auth logs an INSECURE warning.
export HTTP_ADDR="127.0.0.1:8080"

# Zero-trust encryption & HTTP edge guards
export SUTR_ENCRYPTION_KEY="your-32-byte-secret"       # Client-side AES-256-GCM Temporal PayloadCodec
export SUTR_AUTH_TOKENS="tok1:11111111-1111-1111-1111-111111111111:owner"  # Server-bound tenant+role tokens
export SUTR_REQUIRE_AUTH="true"                        # Fail-closed startup guard if no auth tokens configured
export SUTR_WEBHOOK_SECRET="your-wa-hmac-secret"       # Enforces X-Hub-Signature-256 on POST /inbox
export DATABASE_URL="postgres://sutr_app:sutr_app@127.0.0.1:5433/sutr?sslmode=disable" # Non-superuser NOBYPASSRLS role
export LLM_ACTIVITIES_PER_SECOND="10"                   # Server-side rate cap on sutr-llm queue

# Optional Sider v2.2 bus (docs/SIDER.md). Empty address = not used, behaviour unchanged.
export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)"      # compose sider's token (it always checks it); never print it
export SUTR_SIDER_ADDR="127.0.0.1:4000"                # api + worker; host:port of the Sider RESP listener
export SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN"            # required unless the address is loopback, and always for the compose sider (never logged)
export SUTR_SIDER_TLS="false"                          # dial Sider over TLS
export SUTR_SIDER_TIMEOUT_MS="250"                     # per-command deadline; Sider trouble never fails a request
export SUTR_RATE_LLM_PER_MIN="0"                       # api: per-tenant /ask, /manage, /agents/run, /agents/manager/goal per minute (0 = off; needs Sider; fails open)
export SUTR_RATE_INBOX_PER_MIN="0"                     # api: per-tenant verified (HMAC/Bearer) /inbox per minute (0 = off; needs Sider; fails open)
```

---

## Project Layout & Commands

```text
cmd/
  api/          HTTP API (graceful shutdown, scoped token/HMAC guards, CSP, Temporal-first inbox) + Consoles
  worker/       Dual autoscaled Temporal workers (sutr-fleet + rate-limited sutr-llm) + schedules
  sim/          Black-box Hinglish karigar & buyer simulator
internal/
  changes/      Id-only change hints (tenant + session ids) published after ledger commits
  sider/        Optional fail-soft Sider v2.2 client: change pub/sub + rate counters (never the source of truth)
  domain/       Pure Go policy (+ AutonomyConfig + DailyAutoSpendLimitPaise), pricing, karigar ranking, reconciliation
  policy/       Deterministic 4-tier Policy Decision Point, CaMeL taint enforcer, per-goal loop detector & circuit breakers
  tools/        Governed Read+Write Tool Registry (CAS split/reassign, PO, WhatsApp, delegation) & 5 AgentSpecs
  codec/        Client-side AES-256-GCM Temporal PayloadCodec + 1.5 MB Claim-Check guard
  ledger/       Tuned pgxpool store (append-only ledgers, stock locks, CAS ops, tool_executions, agent_sessions/turns, RLS InTenantTx)
  bank/         Idempotent payout gateway boundary + Postgres-backed mock bank
  llm/          Quarantined Q-LLM Hinglish extractor, OpenAI-compatible client, token-boundary hallucination guard
  agent/        Single-turn durable TurnReasoner (OpenAI + Retry-After + Offline + Scripted) & bounded loops
  harness/      Intent-scoped read-only harnesses with fail-closed RBAC, numeric verifier + telemetry
  manager/      Company Manager Orchestrator (directives + handoff bus)
  schedule/     Idempotent Temporal Schedule bootstrapper (IST timezone + anti-thundering-herd jitter)
  activities/   Idempotent Temporal activities (agent runtime + sender-verified inbox + factory sinks + Chaos crash)
  workflow/     AutonomousAgentWorkflow (durable ReAct) + Order, Lot, Payment, Dispatch, Purchase, Inbox, Supervisor
  api/          HTTP routes (/live, /live-stream, /agents, /agents/run, /agent-stream, /manage, /inbox) + embedded Live Stage, Agent Harness UI & Fleet Console
web/            Next.js 15 + React 19 + React Flow + Tailwind v4 editorial UI (:3000, SSE proxy `/api/live-stream` + `web/Dockerfile`)
migrations/
  001_init.sql               Schema, constraints, partial payment index, composite indexes, RLS, append-only triggers
  002_seed_demo.sql          Demo factory + 7 karigars + fabric stock + initial context
  003_autonomous_agents.sql  CAS version columns, agent_sessions, append-only agent_turns, tool_executions, tenant_usage_daily
  004_ddq_hardening.sql      TRANSFER_OUT balance conservation, CaMeL taint columns, TRUNCATE/PAID immutability triggers, sutr_app NOBYPASSRLS + FORCE RLS
DDQ_REPORT.md        Independent due-diligence report (audited at 827a8f7; findings #1–#12, #14 remediated with regression tests)
VERIFICATION.md      Independent 9-part verification & performance audit protocol
docs/SIDER.md        What the optional Sider bus is (and is not) used for, failure behaviour, keys, limits
LICENSE              MIT License
CLAUDE.md / AGENTS.md  Auto-discovered audit instructions for Claude Code & coding agents
```

## Independent Verification & Performance Audit

Want to stress-test this repo independently (or have Claude Code / another coding agent audit orchestration, crash safety, concurrency, security, and performance with custom data)? See **[VERIFICATION.md](./VERIFICATION.md)** (also auto-loaded via `CLAUDE.md` and `AGENTS.md`).

```bash
make up          # Start Postgres (:5433) and Temporal (:7233, UI :8233)
                 # Optional Sider (:4000): export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)"
                 #   docker compose --profile sider up -d sider
                 #   then run bin/api and bin/worker with SUTR_SIDER_ADDR=127.0.0.1:4000 SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN"
make test        # Unit, Temporal time-skipping workflow, and Postgres concurrency tests
make demo        # Full live end-to-end demo with chaos crash recovery
make reset       # Wipe database (and Sider volume) and re-seed fresh demo factory
make down        # Stop Docker containers of every profile (demo, full, sider)
```
