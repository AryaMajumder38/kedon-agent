# CLAUDE.md — Claude Code First-Run, Live UI Launch & Independent Audit Guide

When the user asks you to inspect, test, or evaluate this repository, follow this **two-phase protocol** automatically:
1. **Boot the full stack and open the live UIs first** so the user can immediately interact with the system and watch your tests stream live over SSE.
2. **Run a thorough, independent empirical audit using your own invented test data** — never parrot claims in `README.md` without proving them against the running Postgres, Temporal, Go, and Next.js stack.

> **Explaining the system to the user:** If the user asks *"what is this and why is it different from standard agent frameworks (LangGraph / CrewAI / n8n)?"*, read the **"Why `sutr-os` Is Different"** comparison and durable ReAct flow in [README.md](./README.md), cross-check the honest real-vs-simulated scope in [VERIFICATION.md](./VERIFICATION.md) and prior audit trail in [DDQ_REPORT.md](./DDQ_REPORT.md), and explain it grounded only in what you verified in the code and live tests.

---

## Phase 1: Boot Everything & Open the Live UIs Immediately

### Step 1 — Start the full stack (Zero-install Docker OR Local Go + Node)
Check whether ports `8080` and `3000` are already serving healthy responses (`curl -sf http://127.0.0.1:8080/healthz` and `curl -sf -o /dev/null http://127.0.0.1:3000/`). If not, start everything cleanly:

**Option A — Zero local installs (Docker only — boots Postgres 17, Temporal, Go API, Go Worker, and Next.js `:3000` UI):**
```bash
# Clean start (or omit `down -v` if preserving state)
docker compose --profile demo --profile full --profile sider down -v  # every profile: down skips inactive ones
docker compose --profile full up --build -d
```

**Optional — Sider v2.2 bus (off by default; opt-in profile `sider`):** pushes live-view updates on each Postgres commit instead of per-tab polling, and makes the optional per-tenant rate limits available (`SUTR_RATE_LLM_PER_MIN` / `SUTR_RATE_INBOX_PER_MIN` > 0; default 0 = off). api and worker start and work the same without it (no `depends_on`), and fall back to polling if it goes down. See [docs/SIDER.md](./docs/SIDER.md).
```bash
export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)"   # never print it
export SUTR_SIDER_ADDR=sider:4000
docker compose --profile full --profile sider up --build -d
```

**Option B — Local Go 1.24+ & Node 22+ (recommended if running `go test -race` directly on host):**
```bash
make reset && make build
./bin/worker &
./bin/api &
(cd web && npm install && npm run build && npm run start) &
```
To use Sider with local binaries, run these **instead of** the `./bin/worker &` and `./bin/api &` lines above (or stop those first: a second api cannot bind `:8080` and exits, leaving the one without Sider serving). Export the token first, then start Sider and point both binaries at it:
```bash
export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)"   # never print it
docker compose --profile sider up -d sider          # or a local sider binary on 127.0.0.1:4000
SUTR_SIDER_ADDR=127.0.0.1:4000 SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN" ./bin/worker &
SUTR_SIDER_ADDR=127.0.0.1:4000 SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN" ./bin/api &
```
The compose `sider` always checks the token, even through `127.0.0.1:4000`, so `SUTR_SIDER_TOKEN` must be set (an empty one makes every Sider command fail with `NOAUTH`: api and worker log `sider unreachable` with `class=auth`, the API also `sider subscriptions down`, and the stack runs on polling with rate limits open); only a local sider started without a token can be used without one. Optional rate limits (API only, need Sider, fail open): `SUTR_RATE_LLM_PER_MIN`, `SUTR_RATE_INBOX_PER_MIN` (0 = off; the inbox limit counts only verified HMAC or Bearer callers; with `SUTR_ALLOW_UNSIGNED_WEBHOOKS=true` and no webhook secret no Bearer check runs on `/inbox`, so nothing is counted).

> **Live LLM vs. Offline Mode:**
> - Everything boots and passes all deterministic + offline-agent checks **with zero API keys**.
> - If the user provides an Anthropic key, pass `ANTHROPIC_API_KEY` to both `api` and `worker`: Claude runs on the native Messages API and defaults to `claude-haiku-5-5` (override with `SUTR_LLM_MODEL`). For any other OpenAI-compatible key (Gemini, OpenAI `gpt-4.1`/`gpt-5`/`o3`, OpenRouter, DeepSeek, Groq), pass `SUTR_LLM_API_KEY`, `SUTR_LLM_BASE_URL`, and `SUTR_LLM_MODEL` (the client adapts `max_completion_tokens` for GPT-5+/o-series). With a live key, demo-tenant schedules use the daily cron unless `SUTR_DEMO_SCHEDULES=true`. **Never print, echo, log, or commit any API key.**

### Step 2 — Wait for health & open the UIs for the user
Wait until both endpoints respond HTTP 200:
```bash
until curl -sf http://127.0.0.1:8080/healthz >/dev/null; do sleep 1; done
until curl -sf -o /dev/null http://127.0.0.1:3000/; do sleep 1; done
# Only with the sider profile: wait for the container healthcheck (its HTTP port stays inside the container)
# until [ "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q sider)")" = healthy ]; do sleep 1; done
```
`/healthz` never depends on Sider. With Sider configured but down, the API still serves every view (by polling, with `/dashboard` and `/live-snapshot` on their pre-Sider handlers) and logs one warning per state change and kind (commands, subscriptions), not one per request. If only the worker cannot reach Sider, the API cannot detect it and worker-made changes appear up to 5 s late (the safety interval).

Then **open the primary UIs in the user's browser** (on macOS: `open http://127.0.0.1:3000 http://127.0.0.1:8080/agents`; on Linux: `xdg-open` if available) and immediately share all live URLs with the user:

| UI | URL | What the user can interact with live |
|---|---|---|
| **Live Editorial UI (Primary Demo)** | `http://127.0.0.1:3000` | Conversational Company Manager + Hinglish WhatsApp input, live React Flow agent graph (click any node to inspect tools/sessions), Timeline, Memory & Governance caps, New Order modal |
| **Agent Harness Session UI** | `http://127.0.0.1:8080/agents` | Temporal-style live SSE session tree, turn-by-turn `AgentEvents` stream, inline **Tier-2 HITL Approve / Reject & Replan** cards, CaMeL taint badges, tool policy matrix, `+ Launch Agent` presets |
| **Go Embedded Live Stage** | `http://127.0.0.1:8080/live` | Zero-Node live agent constellation & interactive inspector built directly into the Go binary |
| **Owner Fleet Console** | `http://127.0.0.1:8080/` | Full operational dashboard: orders, lots, warehouse stock, POs, WhatsApp inbox/outbox, `shared_context` blackboard, `agent_messages` bus |
| **Temporal Web UI** | `http://127.0.0.1:8233` | Raw Temporal workflow histories, durable timers, Signals/Updates, and active Schedules |

Leave the servers running while you execute Phase 2 so the user can watch your live test orders, Hinglish karigar breakdowns, Tier-2 HITL pauses, and prompt-injection blocks appear in real time.

---

## Phase 2: Independent Empirical Audit (With Your Own Data)

Read **[VERIFICATION.md](./VERIFICATION.md)** in full and execute its **9-part verification & performance audit protocol**:

1. **Static analysis, Go `-race` tests & Next.js build:** `go vet ./...`, `go test -race -v -count=1 ./internal/...` (against live Postgres; the real-Sider tests in `internal/sider` and `internal/api` use `SIDER_BIN` (a Sider 2.2.x server binary; a missing path or another version fails), else a `sider` 2.2.x on `PATH`, and skip if neither is found), and `cd web && npm run typecheck && npm run build`.
2. **Database immutability & constraints:** Attempt illegal `UPDATE`/`DELETE`/`TRUNCATE` on append-only ledgers, duplicate `(tenant_id, lot_id, stage)` payments, and negative stock via `psql`.
3. **Live mid-payout chaos crash & duplicate bill block:** Run with `SUTR_CHAOS_CRASH_AFTER_TRANSFER=true`, verify worker dies (`exit 137`) post-transfer/pre-`PAID`, replacement worker replays the exact UTR (`replayed=true`), and `COUNT(PAID) == COUNT(mockbank.transfers)`; then send a duplicate vendor bill and confirm zero double-pay + `DUPLICATE_BILL` leak finding.
4. **Concurrent fabric oversell & Saga cancellation:** Fire 10–20 simultaneous orders against a known SKU balance; prove zero oversell (`FOR UPDATE` row lock) and prove `POST /orders/{id}/cancel` executes `ReleaseStock` cleanly (and refuses release post-`CONSUME`).
5. **Live autonomous agents & Company Manager with YOUR OWN data:** Invent your own buyers, garment orders, SKUs, and messy Hinglish WhatsApp breakdowns (e.g. machine breakdown / partial pieces / rework / late ETA). Verify `POST /manage`, `POST /agents/run` (multi-turn `AutonomousAgentWorkflow`, `delegate_to_agent`, CAS `split_lot_cas`/`reassign_lot_cas`, Tier-2 HITL Approve vs. Reject & Replan), `PurchaseWorkflow`, `shared_context`, and `agent_messages`.
6. **Multi-year durability:** Verify active Temporal Schedules (`:8233`), `FactorySupervisorWorkflow` `ContinueAsNew` + signal draining, dual queues (`sutr-fleet` + `sutr-llm`), and `WorkflowReplayer` determinism.
7. **Security, fail-closed RBAC & CaMeL taint:** Test empty role / `karigar` / `manager` / `owner` on `/manage` and `/ask`, verify CaMeL `UNTRUSTED_EXTERNAL` taint blocks financial/PO sinks even across 2-hop delegation & `shared_context`, test prompt injection via `/inbox`, and verify scoped `SUTR_AUTH_TOKENS`, HMAC `X-Hub-Signature-256`, `SUTR_ENCRYPTION_KEY` (AES-256-GCM Temporal payloads), and `sutr_app` `FORCE RLS`.
8. **Load & concurrency benchmarks:** Measure `/dashboard` p50/p95/p99 under 20–50 concurrent clients, 100-request concurrent `/inbox` burst + dedup, multi-order throughput, and multi-worker failover.
9. **Live Frontend & SSE verification:** Verify `:3000`, `:8080/agents`, `:8080/live`, and `:8080/` load with HTTP 200 and zero console/network errors, `/api/live-stream` and `/agent-stream` stream live updates without HTTP/1.1 connection-pool starvation across multiple open tabs, React Flow agent nodes open the inspector on click, and `/agents` displays chronological turns (`Turn 0..N`) + working inline Tier-2 HITL controls.

---

## Audit Ground Rules
- **Always invent your own realistic test payloads** (buyers, orders, karigar Hinglish messages, edge-case quantities, adversarial injections) — do not just run `make demo` and stop.
- **Keep the UI servers running** when you finish so the user can immediately click around and inspect the traces your tests generated.
- **Give an honest, unbiased engineering verdict:** report concrete pass/fail metrics, any real bugs or races discovered, and genuine architectural bottlenecks for scaling to 500 factories.
- **Do not modify application code** unless the user explicitly asks you to fix an issue you found.
