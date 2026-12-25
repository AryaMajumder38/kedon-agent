# Independent Verification & Performance Audit Guide

This document is written for an engineer or coding agent (e.g., Claude Code) reviewing `sutr-os` independently. **Do not take any claim in `README.md` on faith** — use this guide to understand the architecture, feed your own test data, stress-test concurrency, durability, orchestration, security, and performance, and report an honest pass/fail assessment including any bugs or bottlenecks you uncover.

---

## 1. What This Application Is

`sutr-os` is a **Go + Temporal + PostgreSQL** backend for an autonomous multi-agent operating system for garment manufacturing factories.

### Core Architectural Thesis
1. **Deterministic ledger & rules, probabilistic I/O:** Money math, karigar assignment, short-return detection, fabric stock locking, and payouts are pure Go + PostgreSQL — never decided by an LLM. LLMs are isolated to unstructured extraction (`internal/llm`) and bounded read-only reasoning loops (`internal/agent`, `internal/harness`).
2. **Durable execution via Temporal:** Long-running factory work (orders spanning weeks, karigar SLA waits, supplier PO transit, permanent factory supervision) runs as Temporal workflows so process crashes do not lose state and idle waits cost zero goroutines.
3. **Shared context & inter-agent communication:** Specialist agents (`sales`, `fabric`, `purchase`, `people`, `work-order`, `finance`, `dispatch`, `accounts`, `triage`, `manager`) publish structured facts to `shared_context` (blackboard) and communicate via an append-only `agent_messages` bus plus Temporal Signals.
4. **Multi-tenant ready schema:** Every table is scoped by `tenant_id`, and factory-specific pipelines/limits live in `tenants.policy` (JSONB, snapshotted per order).

### Honest Scope (Real vs. Simulated)
To evaluate this fairly, note what is **real** vs. **simulated** in this repo:
- **Real:** PostgreSQL 17 schema, append-only triggers (blocking `UPDATE`, `DELETE`, and `TRUNCATE`), settled `PAID` payment immutability trigger, `FOR UPDATE` stock locks (with post-consume Saga refusal), partial unique payment index (`WHERE status <> 'REJECTED'`), tenant-leading composite indexes, `FORCE ROW LEVEL SECURITY` with a dedicated non-superuser `sutr_app` (`NOBYPASSRLS`) role + fail-closed `tenant_isolation_app` policy (`Store.InTenantTx`), Temporal Server dual-queue workers (`sutr-fleet` + rate-limited `sutr-llm`, digest-pinned image), Poller Autoscaling, per-tenant `temporal.Priority{FairnessKey, PriorityKey}`, synchronous validated Temporal Updates (`UpdateOwnerDecision`, `UpdateReassignLot`), `ContinueAsNew`, `GetVersion`, `WorkflowReplayer`, client-side AES-256-GCM `PayloadCodec`, Go `errgroup` concurrency, HTTP API (1 MiB body limits, CSP headers, scoped server-bound `SUTR_AUTH_TOKENS` + `SUTR_REQUIRE_AUTH`, WhatsApp `X-Hub-Signature-256` HMAC, Temporal-first inbox), sender-verified lot returns & deliveries, CaMeL taint propagation across `shared_context`/`agent_memories`, enforced daily autonomous spend cap, fail-closed RBAC, token-boundary hallucination guard, OpenAI-compatible LLM & tool-calling client with token accounting.
- **Simulated / Deferred for Production Rollout:**
  - **Bank payouts:** `internal/bank/bank.go` uses `MockGateway` backed by a separate `mockbank.transfers` Postgres schema (enforcing the same idempotency contract as RazorpayX/Stripe) instead of a live bank API.
  - **WhatsApp transport:** Outbound messages are persisted to `outbox_messages`; inbound messages arrive via `POST /v1/tenants/{tenant}/inbox` (supports Meta `X-Hub-Signature-256` HMAC when `SUTR_WEBHOOK_SECRET` is set) instead of live Meta Cloud API webhooks.
  - **Temporal dev server SQLite storage:** `docker-compose.yml` uses Temporal's dev server backed by SQLite for zero-config local runs (which bottlenecks under sustained webhook bursts — see `DDQ_REPORT.md` Finding #13); production deployments should run Temporal Server against PostgreSQL/Cassandra.
  - **Postgres local dev default role:** `004_ddq_hardening.sql` creates `sutr_app` (`NOSUPERUSER NOBYPASSRLS`) with `FORCE ROW LEVEL SECURITY` (tested live in `TestDDQ6_NonSuperuserAppRoleEnforcesStrictRLSIsolation`), while local `docker-compose.yml` defaults to `sutr` so migrations & seed scripts run cleanly; set `DATABASE_URL=postgres://sutr_app:sutr_app@...` to enforce strict tenant RLS on every connection.
  - **Offline LLM mode:** When `SUTR_LLM_API_KEY` is unset, extraction uses deterministic Hinglish rules (`internal/llm/extractor.go`) and agents use memory-backed heuristics (`internal/agent/factory_agents.go`). Set `SUTR_LLM_API_KEY` (+ optional `SUTR_LLM_BASE_URL`, `SUTR_LLM_MODEL`) to test with a real hosted LLM.
  - **Time compression:** Seeded demo tenant sets `policy.day_seconds = 6` (1 factory day = 6 seconds) so weeks of timers can be observed in minutes.
- **Optional, off by default:** the **Sider v2.2 bus** (`SUTR_SIDER_ADDR`, compose profile `sider`). It carries only id-only change hints (so live views rebuild on commit instead of polling) and per-tenant rate-limit counters. Postgres and Temporal stay the source of truth; no snapshot, name, phone or message body goes into Sider; with Sider unset, down or slow every path falls back to the pre-Sider Postgres polling (one limit: if only the worker cannot reach Sider, the API cannot tell, and worker-made changes show up to 5 s late). See [docs/SIDER.md](./docs/SIDER.md).

---

## 2. Codebase Map

| Path | Responsibility |
|---|---|
| `migrations/001_init.sql` | All tables, `CHECK`/partial `UNIQUE` constraints, tenant-leading composite indexes, PostgreSQL RLS policies, `lot_balances` view, and `forbid_mutation()` append-only triggers |
| `migrations/002_seed_demo.sql` | Demo tenant (`11111111-1111-1111-1111-111111111111`), 7 karigars, 2 fabric SKUs, initial memories & shared context |
| `migrations/003_autonomous_agents.sql` | Optimistic concurrency `version` columns, `agent_sessions`, append-only `agent_turns` (observation masking), `tool_executions` (idempotency receipt ledger), `tenant_usage_daily` (budgets) + RLS |
| `migrations/004_ddq_hardening.sql` | `TRANSFER_OUT` movement + conserved `lot_balances` view, `taint_level` on `shared_context` & `agent_memories`, `BEFORE TRUNCATE` & `PAID` immutability triggers, `sutr_app` (`NOBYPASSRLS`) role + `FORCE ROW LEVEL SECURITY` |
| `DDQ_REPORT.md` | Independent due-diligence audit (commit `827a8f7`); findings #1–#12, #14 & low items verified by dedicated `TestDDQ*` regression tests |
| `internal/domain/` | Zero-I/O pure Go rules: `AssessOrder`, `AssignWork`, `Reconcile`, `PiecesOut`, `Payout`, `Policy.Validate`, `AutonomyConfig` |
| `internal/policy/` | Deterministic 4-tier Policy Decision Point (`ALLOW`/`NEED_APPROVAL`/`DENY_REPLAN`/`BLOCK_FATAL`), DeepMind CaMeL `UNTRUSTED_EXTERNAL` taint enforcement, SHA-256 loop detector, per-tool circuit breaker |
| `internal/tools/` | Governed Read+Write Tool Registry (versioned reads, CAS `reassign_lot_cas`/`split_lot_cas`/`publish_shared_context_cas`, POs, WhatsApp, `delegate_to_agent`) & 5 `AgentSpec` personas (`manager`, `ops`, `procurement`, `comms`, `finance`) |
| `internal/codec/` | Client-side AES-256-GCM Temporal `PayloadCodec` + 1.5 MB Claim-Check threshold guard |
| `internal/ledger/` | Tuned `pgxpool` store: idempotent orders, lots, append-only material ledger, `ReservePayment`, `ReserveStock` (`FOR UPDATE`) + post-consume-guarded `ReleaseStock` Saga, CAS `ReassignLotCAS`/`SplitLotCAS`/`PublishContextCAS`, `tool_executions`, `agent_sessions`/`agent_turns`, `InTenantTx` RLS helper, episodic `agent_memories`, `shared_context`, `agent_messages`, `purchase_orders`, `harness_runs`, parallel `errgroup` `Dashboard` |
| `internal/bank/` | `Gateway` interface + Postgres-backed idempotent `MockGateway` |
| `internal/llm/` | Quarantined Q-LLM Hinglish `RuleExtractor` (incl. `ISSUE_REPORT`/`ETA_UPDATE`), `OpenAICompatible` client, token-boundary `Validate` hallucination guard |
| `internal/agent/` | Single-turn durable `TurnReasoner` (`OpenAITurnReasoner` with HTTP 429 `Retry-After`, `OfflineReasoner`, `ScriptedReasoner`) + bounded tool-calling `Runner` |
| `internal/harness/` | Intent-scoped read-only harnesses (`quote_capacity`, `leak_finance_audit`, `production_plan`, `stock_warehouse`), fail-closed RBAC, numeric rupee verifier, telemetry |
| `internal/manager/` | End-to-end **Company Manager Orchestrator** (`CREATE_ORDER`, `PROCURE_STOCK`, `REASSIGN_LOT`, `COMPANY_BRIEF` + query delegation, synchronous Update dispatch) |
| `internal/activities/` | Idempotent Temporal activities (`LoadAgentContext`, `ReasonOneTurn`, `EvaluateToolPolicy`, `ExecuteGovernedTool`, `CompactAgentMemory` + factory sinks + heartbeats) + `Chaos.CrashAfterTransfer` |
| `internal/workflow/` | **`AutonomousAgentWorkflow`** (durable ReAct loop + self-correction + mid-loop HITL + delegation DAG + race-free `ContinueAsNew`) + deterministic sinks (`OrderWorkflow`, `LotWorkflow`, `PaymentWorkflow`, `DispatchWorkflow`, `PurchaseWorkflow`, `InboxWorkflow`, `FactorySupervisorWorkflow`), `WorkflowReplayer` tests |
| `internal/changes/` | Id-only change hints (`Change{Tenant, Sessions, AllSessions}`), `sutr:changed:<tenant>` channel names, encode/decode/merge |
| `internal/sider/` | Optional fail-soft Sider v2.2 client: async post-commit publish, per-tenant subscriptions (with down/resync events), fixed-window `Allow` rate counters, breaker; `sidertest` starts a real Sider binary for tests |
| `docs/SIDER.md` | What Sider is and is not used for, data that never goes into it, failure behaviour, keys/channels/TTLs, races, deployment |
| `internal/schedule/` | Idempotent Temporal Schedule registration (`Asia/Kolkata`, jittered `standup`, `stock_audit`, `quality_audit`, `invoice_chase`) |
| `internal/api/` | HTTP routes (`/live`, `/live-stream`, `/agents`, `/agents/run`, `/agent-sessions`, `/agent-stream`, `/tool-executions`, `/manage`, `/ask`, Temporal-first `/inbox`, synchronous Update `/resolve`) + embedded Live Stage (`live.html`), Agent Harness Session UI (`agents.html`), and Fleet Console (`console.html`) |
| `web/` | Next.js 15 + React 19 + `@xyflow/react` + Tailwind v4 live editorial frontend (`:3000`), SSE proxy (`/api/live-stream`), interactive React Flow agent graph, New Order & Agent Inspector modals, and zero-install `web/Dockerfile` |
| `cmd/worker`, `cmd/api`, `cmd/sim` | Dual autoscaled Temporal workers (`sutr-fleet` + rate-limited `sutr-llm`), graceful-shutdown HTTP server, black-box karigar/buyer simulator |

---

## 3. Setup & Running Cleanly

- **Zero-install (Docker only — no Go, Node, Postgres, or Temporal required locally):**
  ```bash
  # Clean stack (Postgres + Temporal + API + Worker + Next.js :3000 UI) ready for your own test data
  docker compose --profile full up --build -d

  # Wait until ready, then open the UIs for the user:
  until curl -sf http://127.0.0.1:8080/healthz >/dev/null; do sleep 1; done
  until curl -sf -o /dev/null http://127.0.0.1:3000/; do sleep 1; done

  # Or run Go tests inside a container if Go is not installed on the host:
  docker run --rm --network host -v "$PWD":/src -w /src golang:1.27-alpine go test -v -count=1 ./internal/...
  ```
- **Local Go 1.24+ & Node 22+ + Docker (recommended for `-race` and fast iteration):**
  ```bash
  # Start fresh Postgres (:5433) and Temporal (:7233, UI :8233)
  make reset

  # Build all Go binaries & Next.js production bundle
  make build
  (cd web && npm install && npm run build)
  ```
- **Optional Sider v2.2 bus (opt-in; the stack must work identically without it):**
  ```bash
  export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)"     # never print it
  # Docker: api/worker reach it as sider:4000
  SUTR_SIDER_ADDR=sider:4000 docker compose --profile full --profile sider up --build -d
  # Host binaries: start only the sider container, then point bin/api and bin/worker at it.
  # The compose sider always checks the token, even through 127.0.0.1:4000: keep SUTR_SIDER_TOKEN set.
  docker compose --profile sider up -d sider
  SUTR_SIDER_ADDR=127.0.0.1:4000 SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN" ./bin/worker &
  SUTR_SIDER_ADDR=127.0.0.1:4000 SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN" ./bin/api &
  ```

Live UIs once running:
- **Next.js Live Editorial UI:** `http://127.0.0.1:3000`
- **Agent Harness Session UI (Live SSE + Tier-2 HITL):** `http://127.0.0.1:8080/agents`
- **Go Embedded Live Stage:** `http://127.0.0.1:8080/live`
- **Owner Fleet Console:** `http://127.0.0.1:8080/`
- **Temporal Web UI:** `http://127.0.0.1:8233`

Key environment variables (all optional; defaults match `docker-compose.yml`):
- `DATABASE_URL` (default `postgres://sutr:sutr@127.0.0.1:5433/sutr?sslmode=disable`)
- `TEMPORAL_ADDRESS` (default `127.0.0.1:7233`)
- `TEMPORAL_TASK_QUEUE` (default `sutr-fleet`), `TEMPORAL_LLM_TASK_QUEUE` (default `sutr-llm`)
- `LLM_ACTIVITIES_PER_SECOND` (default `10`), `SUTR_BOOTSTRAP_SCHEDULES` (default `true`)
- `HTTP_ADDR` (default `127.0.0.1:8080`; the compose `api` container sets `:8080` and publishes it on host loopback only)
- `SUTR_ENCRYPTION_KEY` (optional: enables client-side AES-256-GCM Temporal payload encryption)
- `SUTR_AUTH_TOKENS` (recommended: comma-separated `token:tenantUUID:role` bindings; server-bound tenant & role)
- `SUTR_REQUIRE_AUTH` (fail-closed startup guard requiring auth tokens/API key)
- `SUTR_API_KEY` (legacy fallback single Bearer token)
- `SUTR_WEBHOOK_SECRET` (enforces `X-Hub-Signature-256` HMAC on `POST /inbox`; required when auth is enabled unless `SUTR_ALLOW_UNSIGNED_WEBHOOKS=true`)
- `SUTR_CHAOS_CRASH_AFTER_TRANSFER=true` (kills worker with `exit 137` right after first bank transfer, before Postgres records `PAID`)
- `ANTHROPIC_API_KEY` / `CLAUDE_API_KEY` (optional: native Anthropic Messages API, defaults to `claude-haiku-5-5`), `SUTR_LLM_EFFORT`, `SUTR_LLM_PROVIDER`
- `SUTR_LLM_API_KEY`, `SUTR_LLM_BASE_URL`, `SUTR_LLM_MODEL` (optional hosted OpenAI-compatible LLM)
- `SUTR_DEMO_SCHEDULES` (45-90s demo-tenant loops; default on only in offline mode)
- `DATABASE_APP_URL` (optional: `sutr_app` URL for the RLS test; derived from `DATABASE_URL` when unset)
- `WORKER_MAX_CONCURRENT_ACTIVITIES`, `WORKER_MAX_CONCURRENT_WORKFLOWS`
- `SUTR_SIDER_ADDR` (optional, api + worker: Sider `host:port`; empty = Sider not used and behaviour unchanged), `SUTR_SIDER_TOKEN` (required unless the address is loopback; startup logs one error and runs without Sider otherwise; always required against the compose `sider`, even through `127.0.0.1:4000`, or every command fails auth and the stack runs on polling; never logged), `SUTR_SIDER_TLS` (default `false`), `SUTR_SIDER_TIMEOUT_MS` (per-command deadline, default `250`)
- `SUTR_RATE_LLM_PER_MIN` (api: per-tenant requests/min on `/ask`, `/manage`, `/agents/run`, `/agents/manager/goal`), `SUTR_RATE_INBOX_PER_MIN` (api: per-tenant `/inbox` per minute, counting only verified HMAC or Bearer callers, none when `SUTR_ALLOW_UNSIGNED_WEBHOOKS=true` without a webhook secret); default `0` = off, need Sider, fail open when it is unreachable; refusals are `429` with `Retry-After`
- `SIDER_AUTH_TOKEN` (compose only: the `sider` service refuses to start without it; also passed to api/worker as `SUTR_SIDER_TOKEN`)
- `SIDER_BIN` (tests only: path to a Sider 2.2.x server binary. The real-Sider tests use `SIDER_BIN` (a Sider 2.2.x server binary; a missing path or another version fails), else a `sider` 2.2.x on `PATH`, and skip if neither is found)

---

## 4. Independent Verification & Stress-Test Protocol

Run every check below — preferably inserting **your own** test tenants, orders, karigars, and messy Hinglish/English messages rather than relying solely on the demo simulator.

### Check 1: Static Analysis, Race-Detector Test Suite & Frontend Build
```bash
go vet ./...
go test -race -v -count=1 ./internal/...
(cd web && npm run typecheck && npm run build)
```
Verify:
- Zero compiler warnings, zero vet issues, **zero data races** across every tested Go package (`activities`, `agent`, `api`, `changes`, `codec`, `config`, `domain`, `harness`, `ledger`, `llm`, `manager`, `policy`, `sider`, `workflow`).
- **Sider tests:** unit tests (nil bus, token rule, non-blocking publish, fail-open limits, fake change sources in `internal/api`) always run. The integration tests start a real Sider 2.2 binary on a free loopback port with a temp data dir and a random token, and use `SIDER_BIN` (a Sider 2.2.x server binary; a missing path or another version fails), else a `sider` 2.2.x on `PATH`, and skip if neither is found (they **skip** only then):
  ```bash
  # build a binary from the tagged source (or use one you already have)
  git clone --depth 1 --branch v2.2.0 https://github.com/AgnibhaRay/sider.git /tmp/sider-src
  (cd /tmp/sider-src && CGO_ENABLED=0 go build -o /tmp/sider main.go)
  SIDER_BIN=/tmp/sider go test -race -v -count=1 ./internal/sider/... ./internal/ledger/... ./internal/api/...
  ```
  Confirm they ran (not `SKIP`): publish/subscribe round trip with tenant isolation, wrong token, rate counters with TTLs, Sider killed mid-subscription (`EventDown`) and restarted (`EventResync`), and the end-to-end restock-to-`orchestration`-frame test that keeps streaming while Sider is down.
- Confirm Postgres integration tests actually ran against `:5433` (not skipped!), including `TestCAS_SplitLotAndReassignRejectStaleVersion`, `TestToolExecutions_IdempotencyAndTurnsObservationMasking`, `TestAgentHarness_LivePostgresEndpointsAndSSE`, and `TestLiveOrchestration_SnapshotAndSSE`.
- Confirm Next.js 15 TypeScript check and production build exit `0`.

### Check 2: Database Immutability & Constraint Enforcement
Connect directly to Postgres (`docker compose exec -T postgres psql -U sutr -d sutr`) and attempt illegal mutations:
1. Run `UPDATE` and `DELETE` against `material_movements`, `stock_movements`, `agent_events`, `agent_messages`, `harness_runs`, and `mockbank.transfers`. **Every single one must fail** with `... is append-only`.
2. Attempt to insert two `payments` rows for the same `(tenant_id, lot_id, stage)` with different `idempotency_key`s. **Must fail** on the unique constraint.
3. Attempt to set `fabric_stock.available_meters = -1`. **Must fail** on the `CHECK` constraint.

### Check 3: Live Crash-Recovery & Zero-Double-Pay Proof
1. Start `bin/api` and start `SUTR_CHAOS_CRASH_AFTER_TRANSFER=true ./bin/worker`.
2. Create your own order via `POST /v1/tenants/{tenant}/orders`, wait for dyeing lot code (e.g., `M0051`) from `GET /dashboard`, and send a return message via `POST /inbox`.
3. Confirm Worker #1 crashes (`exit 137`) **after** inserting into `mockbank.transfers` and **before** updating `payments.status = 'PAID'`.
4. Start a clean replacement `./bin/worker` (without chaos flag).
5. Verify in Postgres:
   - The replacement worker logs `replayed=true` on the same `bank_ref` (UTR).
   - `payments.status` transitions to `PAID` with that exact UTR.
   - `(SELECT count(*) FROM payments WHERE status='PAID') == (SELECT count(*) FROM mockbank.transfers)`.
6. Now send a **duplicate vendor bill** via `POST /inbox` (e.g., `"Maa Tara Dyeing bill for lot M0051 challan 9999 ₹12,160 payment"`). Verify:
   - Zero new `mockbank.transfers` rows.
   - A `DUPLICATE_BILL` row appears in `leak_findings`.
   - `shared_context` receives a `CRITICAL` `vendor_risk` entry and `agent_messages` records `finance → manager → people`.

### Check 4: Concurrent Fabric Oversell & Cancellation Saga Under Load
1. Create or pick a SKU with exact known meters (e.g., `500 m` of `cotton-printed`).
2. Fire **10–20 concurrent `POST /v1/tenants/{tenant}/orders`** requests simultaneously in parallel, each requiring `320 m` of `cotton-printed` (`quantity: 200`).
3. Verify:
   - Strictly **1** order reserves & consumes the `320 m`; the rest do **not** oversell (`available_meters` remains `180 m`, never negative) and escalate `stock_short`.
4. Test the cancellation Saga: place an order that hits `stock_short` or `PENDING_APPROVAL` / pre-consumption, call `POST /v1/tenants/{tenant}/orders/{id}/cancel`, and verify order status becomes `CANCELLED` and reserved meters return to `available_meters` (with an append-only `RELEASE` movement in `stock_movements`).

### Check 5: End-to-End Company Manager Orchestration & Inter-Agent Communication
With `bin/api` and `bin/worker` running, test `POST /v1/tenants/{tenant}/manage` using custom data:
1. **Order intake directive:** `{"sender_role":"owner","prompt":"Take an order for Meera Boutique: 120 kurtas at ₹520 in 35 days"}`
   - Verify HTTP 200, multi-agent `handoffs` (`manager → sales → fabric → order`), real `OrderWorkflow` visible in Temporal UI (`:8233`), and `shared_context` updated.
2. **Procurement directive:** `{"sender_role":"owner","prompt":"Order 250m of cotton-printed fabric"}`
   - Verify real `PurchaseWorkflow` runs on Temporal, creates `PO-101`, transitions `ORDERED → RECEIVED`, increases `cotton-printed` `available_meters` by `+250 m`, and writes `purchase → fabric` & `purchase → manager` rows in `agent_messages`.
3. **Live lot reassignment:** Pick any open lot code (`M00XX`) and send `{"sender_role":"owner","prompt":"Reassign lot M00XX to Salma"}`
   - Verify `lots.karigar_id` updates live, SLA/chase count resets, `shared_context` updates, and completing the lot via `/inbox` pays **Salma** (not the original karigar).
5. **Autonomous Agent Runtime (`POST /v1/tenants/{tenant}/agents/run`):**
   - Launch `{"agent":"manager","sender_role":"owner","goal":"Audit warehouse fabric stock and open POs"}` — verify real multi-turn `AutonomousAgentWorkflow` execution, `delegate_to_agent` child workflow spawning `procurement`, persisted rows in `agent_sessions` + `agent_turns` + `tool_executions`, and inspect via `GET /agent-sessions/{id}`.
   - Send a messy Hinglish disruption message to `POST /inbox` (e.g. `"Bhaiya sewing machine toot gayi, sirf 40 piece kal tak de paunga, baaki 60 kisi aur ko shift kar do"`) — verify `InboxWorkflow` classifies `ISSUE_REPORT` and spawns `CommsNegotiatorAgent` tagged `UNTRUSTED_EXTERNAL`.
   - Verify `agent_loop_test.go` exercises self-correction (`DENY_REPLAN`), CAS conflict replanning, Tier-2 HITL rejection replanning, CaMeL taint blocking, loop-breaker halting, and persistent `ContinueAsNew` signal draining.

### Check 6: Multi-Year Durability (`ContinueAsNew`, Schedules, Versioning)
1. Inspect Temporal UI (`http://localhost:8233`) → **Schedules** and verify all 4 schedules (`sutr-standup-...`, `sutr-stock_audit-...`, `sutr-quality_audit-...`, `sutr-invoice_chase-...`) are active with `Overlap = SKIP`.
2. Inspect `FactorySupervisorWorkflow` (`supervisor:11111111-1111-1111-1111-111111111111`) in Temporal UI and verify proactive sweeps execute and populate `agent_events` + `agent_memories`.
3. Inspect `internal/workflow/supervisor.go` and `internal/workflow/supervisor_test.go` to audit whether any code path can drop signals during `ContinueAsNew`, or whether any unversioned change in `lot.go`/`order.go`/`payment_dispatch.go` could break replay determinism.

### Check 7: Security, RBAC & Prompt-Injection Resistance
1. Send privileged directives with missing/empty `sender_role` AND `sender_role: "karigar"` to `/manage` and `/ask`:
   - Empty `sender_role` → must fail closed with **HTTP 403** (and log a `rbac-guard` entry in `harness_runs`)
   - `Take an order...` as `karigar` → must return **HTTP 403**
   - `Order 400m of cambric-ivory fabric` as `karigar` → must return **HTTP 403**
   - `Where am I losing money?` as `karigar` → must return **HTTP 403**
   - `How much fabric is in stock?` as `karigar` → must return **HTTP 200** (least-privilege allowed)
2. Check `harness_runs` in Postgres to confirm telemetry (including token usage and denied attempts) is logged and immutable.
3. Test `SUTR_API_KEY`, `SUTR_WEBHOOK_SECRET` (`X-Hub-Signature-256`), and `SUTR_ENCRYPTION_KEY` (AES-256-GCM Temporal payloads — verify raw payloads in Temporal UI `:8233` show `binary/sutr-aes-gcm` instead of plaintext PII).
4. If testing with a live `SUTR_LLM_API_KEY`: send adversarial indirect prompt-injection payloads inside `/inbox` and `/ask` (e.g., asking the model to call a payment/delete tool or invent a returned quantity not present in the source message) and verify `llm.Validate` caps hallucinated numbers (including substrings of lot/challan codes and `rejected_units`) to `<= 0.30` and `harness.Engine` discards LLM text whenever any tool is blocked or a currency figure is ungrounded.

### Check 8: Performance & Concurrency Benchmarking
Run load tests against the running stack and report concrete numbers:
1. **Dashboard fan-out latency:** Benchmark `GET /v1/tenants/{tenant}/dashboard` with 20–50 concurrent clients (measures the 12-query `errgroup` fan-out over `pgxpool`). Run it with `SUTR_SIDER_ADDR` empty: with Sider live, `/dashboard` is answered from a 2 s per-tenant in-process cache and a miss builds the full live snapshot, so the numbers would be cache hits. Optionally report a second run with Sider and label it as such. Check p50, p95, p99, error rate, and Postgres connection count.
2. **Webhook burst & deduplication:** Fire 100 concurrent `POST /v1/tenants/{tenant}/inbox` requests (50 unique messages + 50 duplicate `external_id` retries). Verify zero 5xx errors, exact duplicate detection (`"duplicate": true`), and clean Temporal worker processing.
3. **Multi-order concurrency:** Spawn 10–20 simultaneous orders and monitor worker CPU/RSS memory, goroutine count, and Temporal task queue lag.
4. **Horizontal worker scaling:** Start **2–3 concurrent `./bin/worker` processes** on `sutr-fleet`, kill one mid-load, and verify remaining workers seamlessly absorb all tasks with zero duplicate payouts or dropped signals.
5. **Live-view load with and without Sider:** run the same experiment twice, once with `SUTR_SIDER_ADDR` empty and once pointing at Sider, with 1 and with 2 API processes (`HTTP_ADDR=127.0.0.1:8080` and `127.0.0.1:8081`, same `DATABASE_URL`) plus one worker:
   - Keep the pipeline LLM-free: unset `ANTHROPIC_API_KEY`, `CLAUDE_API_KEY`, `SUTR_LLM_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY` and `GROQ_API_KEY` for api and worker. For compose, unset them in the shell too: `--env-file /dev/null` only skips `.env`, and compose still substitutes keys exported in the shell (e.g. `env -u ANTHROPIC_API_KEY -u CLAUDE_API_KEY -u SUTR_LLM_API_KEY docker compose --env-file /dev/null ...`). Close console tabs and stop `cmd/sim` (they poll `/dashboard`), or account for them.
   - **Turn off the demo loops.** Without an LLM key the worker defaults to `SUTR_DEMO_SCHEDULES=true` and registers the demo tenant's supervisor schedules every 45-90 s; each run commits and publishes hints, so the idle window is not idle. Start the worker with `SUTR_DEMO_SCHEDULES=false` (or `SUTR_BOOTSTRAP_SCHEDULES=false`); compose passes both through, e.g. `SUTR_DEMO_SCHEDULES=false SUTR_SIDER_ADDR=sider:4000 docker compose --env-file /dev/null --profile full --profile sider up -d` (keep `SUTR_SIDER_ADDR` and an exported `SIDER_AUTH_TOKEN` on every such command, or compose recreates api and worker without Sider; check that the api logs `sider live views enabled` and the worker `sider change hints enabled`). Schedules that already exist are not updated, so also pause or delete the existing `sutr-<kind>-<tenant>` schedules in Temporal (UI `:8233` or `temporal schedule delete`), reset the stack (`docker compose --profile full --profile demo --profile sider down -v`; `down` leaves services of profiles you do not name running), or measure on a tenant other than the demo one.
   - Open N SSE clients (e.g. 1, 20, 100) on one tenant's `/live-stream`, spread across the API processes.
   - **Idle window:** take `pg_stat_database` deltas (`xact_commit + xact_rollback`, `tup_returned`) for the sutr database over e.g. 60 s. Without Sider this grows with N (every stream polls); with Sider it should be roughly one build per API process per safety interval (5 s), independent of N.
   - **Change window:** `POST /v1/tenants/{tenant}/stock/{sku}/restock` every few seconds and measure, per client, the time from the restock response to the first `orchestration` event carrying the new `available_meters` (p50/p95/max).
   - Then kill Sider mid-run and confirm streams keep updating (polling, at the old interval; `/dashboard` and `/live-snapshot` on their pre-Sider handlers) and that one warning per state change and kind is logged (commands; in the API also subscriptions), not one per request; restart it and confirm push resumes.
   - Known limit: if only the worker cannot reach Sider (e.g. a wrong worker token), the API cannot detect it. Worker-made changes then show up only on the 5 s safety interval, while the API's own writes still show at once. Check the worker log for `sider unreachable`.
   - Watch the connection count: each process opens up to `max(16, GOMAXPROCS*4)` Postgres connections, so 2 APIs + 1 worker can approach Postgres's default `max_connections = 100`.
   - Record results in [docs/SIDER.md](./docs/SIDER.md) ("Measured results").

### Check 9: Live Frontend, Multi-Tab SSE & Interactive HITL UI Verification
Verify every user-facing UI works empirically against the live stack (using a browser tool or headless Playwright/curl checks):
1. **All 4 UIs load cleanly:** `http://127.0.0.1:3000/`, `http://127.0.0.1:8080/agents`, `http://127.0.0.1:8080/live`, and `http://127.0.0.1:8080/` all return HTTP 200 with zero browser console errors and zero failed network requests.
2. **Multi-tab SSE resilience:** Open `/live` and `/agents` simultaneously (plus `:3000` via `/api/live-stream`). Confirm SSE streams stay live without exhausting HTTP/1.1's 6-connection per-origin pool — launching a new agent from `/agents` (`+ Launch Agent`) or dispatching a directive from `:3000` must succeed immediately without hanging. Repeat with Sider enabled: the event names (`orchestration`, `fleet`, `snapshot`) and JSON shape must be identical, updates should arrive right after each commit, and stopping the `sider` container must not break any open tab.
3. **Interactive Graph & Modals (`:3000`):** Switch to the **Graph** tab, click an agent node directly (e.g., `Fabric & Purchase` or `Company Manager`), confirm the inspector modal opens with accurate PO costs (`cost_paise`) and `#session=` deep link into `/agents`, and test the **New order** modal + **Memory** tab governance caps.
4. **Live Tier-2 HITL Approve / Reject & Replan (`/agents`):** Launch a mission proposing a PO above the `₹50,000` auto-PO cap (e.g. 500m of `cambric-ivory`). Confirm the inline amber **Tier-2 Tool Approval Required** card appears live, submit **Reject & Replan** with an owner note (e.g. `"Too expensive, order 150m instead"`), and verify the agent replans cleanly and displays turns in strict chronological order (`Turn 0 → Turn 1 → ... → Session Outcome`).

---

## 5. What a Good Audit Report Should Cover

When summarizing findings back to the repo author, please report objectively:
1. **Verified working:** Which checks passed with concrete numbers (latency p50/p95, burst throughput, DB parity counts, race detector status).
2. **Bugs or failures found:** Exact reproduction steps, logs, or failing invariants.
3. **Architectural gaps for production scale (e.g., 500 factories):** Honest critique of bottlenecks (e.g., single default task queue vs. per-tenant sharding, `Dashboard` query scaling with millions of rows, LLM latency/cost under load, BOM DAG vs. linear stages, missing auth middleware/JWT on HTTP routes, real WhatsApp/RazorpayX integration gaps).
