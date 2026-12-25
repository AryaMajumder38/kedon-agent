# Sider in sutr-os

[Sider](https://github.com/AgnibhaRay/sider) v2.2 is an optional key-value and pub/sub server.
sutr-os uses it for two things only:

1. **Change hints.** After a Postgres transaction commits, the ledger store publishes a small
   "these ids changed" message for the tenant. Each API process subscribes per tenant and uses the
   hints to rebuild live views when something changed, instead of every open stream polling Postgres
   on its own timer.
2. **Rate-limit counters.** Fixed-window per-tenant request counters shared by every API process.

Postgres and Temporal remain the source of truth. Sider is off unless `SUTR_SIDER_ADDR` is set, and
with it unset every code path behaves exactly as before Sider was added.

## What Sider is not used for

None of these read from or depend on Sider, and none ever will without a new design:

- money, payments, bank transfers, ledgers, stock and stock reservations;
- idempotency keys, tool-execution receipts, approvals and escalations;
- daily token budgets, spend caps and autonomy limits;
- sessions, auth tokens, roles or tenant checks;
- Temporal workflow code (`internal/workflow`). Workflows must stay deterministic, so only
  activities, the ledger store and API handlers talk to Sider.

## Data that never goes into Sider

Snapshots never leave the process: customer and karigar names, phone numbers, message bodies,
orders, amounts, dashboards and agent turns. A change hint carries the tenant id (in the channel
name) and at most 32 agent workflow ids; above 32 ids it becomes "all sessions". The payload has
one of three forms:

- `{}`: something of the tenant changed, no agent session in particular (stock, lots, orders,
  payments and most other writes);
- `{"s":["<workflow id>",...]}`: these agent sessions changed (up to 32 ids);
- `{"a":true}`: all of the tenant's agent sessions may have changed.

Rate-limit keys hold only an integer count.

Built snapshots are shared between viewers and briefly cached **in process memory only**.

## Where it is wired

| Piece | Code | What it does |
|---|---|---|
| Config | `internal/config` | `SUTR_SIDER_ADDR`, `SUTR_SIDER_TOKEN`, `SUTR_SIDER_TLS`, `SUTR_SIDER_TIMEOUT_MS` (default 250), `SUTR_RATE_LLM_PER_MIN`, `SUTR_RATE_INBOX_PER_MIN` (0 = off) |
| Hints | `internal/changes` | `Change{Tenant, Sessions, AllSessions}`, channel names, encode/decode/merge |
| Client | `internal/sider` | fail-soft `*sider.Bus`: async publish queue, per-tenant subscriptions, `Allow`, breaker, logging |
| Publishers | `internal/ledger` | every mutating `Store` method calls `s.changed(...)` once, after the commit, never inside the transaction, and publishes nothing on error |
| Consumers | `internal/api` | per-tenant hub, shared feeds for `/live-stream`, `/agent-stream`, `/agent-sessions/{id}/stream`, read cache for `/live-snapshot` and `/dashboard`, rate-limit middleware |
| Processes | `cmd/api`, `cmd/worker` | build the bus when the address is set, set `store.Changes`, close it on shutdown. The API wraps the bus so its own commits also invalidate in process (see "Read your own writes") |

Both the API and the worker publish, because both write to Postgres (the worker through activities).
Only the API subscribes.

## How live views use the hints

- Each API process keeps **one feed per (view, tenant)**, plus one per agent session for the session
  stream. Every SSE client of that tenant shares it. The event names and JSON (`orchestration`,
  `fleet`, `snapshot`) are unchanged, so the web app needs no change.
- A feed rebuilds when a hint for its tenant arrives (session feeds only when the hint touches their
  workflow id), with a 50 ms debounce and at most one build per 250 ms. Wakes that arrive during a
  build are merged into one more build. A frame is only sent when its hash changed.
- A tenant counts as **live** only while its subscription is live **and** this process's own bus
  is healthy (`Bus.Healthy()`: false while the breaker is open and for 5 s after any failed Sider
  command). While live, a 5 s safety timer rebuilds anyway, so a missed hint means at most a
  5 s slower update, never wrong data. When not live, feeds poll at the old interval.
- The session stream also re-queries Temporal every second regardless of hints, because workflow
  state can change without a Postgres commit.
- A slow client never blocks a feed: each viewer holds only the latest frame.

## Failure behaviour

| Situation | What happens |
|---|---|
| `SUTR_SIDER_ADDR` empty | No bus. Old handlers and polling cadence, no rate limits. |
| Address not loopback and no token | `sider.New` returns `ErrInsecure`. The process logs one error (without any token) and runs without Sider. |
| Sider not running at startup | Startup does not wait or fail. A background ping makes the bus log one warning (`sider unreachable`); the API logs one more, for the other kind (`sider subscriptions down`), when the first viewer subscribes. Views poll until the tenant is live. |
| Sider down, slow or killed while running | Every command has a deadline (`SUTR_SIDER_TIMEOUT_MS`). After an error a breaker skips commands for 500 ms, doubling up to 5 s, and `Bus.Healthy()` stays false for 5 s after the last error. Publishes are dropped (counted), rate limits allow every request, and the tenant is not live, so feeds poll Postgres at the old interval (live 1.2 s, session 1 s, fleet 1.5 s) and `/dashboard` and `/live-snapshot` run their pre-Sider handlers, without the cache. No request fails because of Sider. |
| Hints lost while the subscription stays up (slow or partly misconfigured Sider) | If this process's own commands fail, it is unhealthy and polls, as above. Otherwise the 5 s safety timer bounds the delay. |
| Only the worker cannot reach Sider | **The API cannot detect this**: its subscription and commands are fine, but the worker's hints never arrive. Changes made by the worker (activity commits such as agent turns, lot updates and payments) show up in live views only on the 5 s safety timer, and in `/dashboard` and `/live-snapshot` once the 2 s cache entry expires. The API's own writes still show at once. The worker's log says `sider unreachable`. |
| Sider back | Subscriptions report "resync": the generation moves on first, then the tenant is live again, each feed rebuilds at once, and nothing cached while down is served. |
| Wrong token | Same as down: commands fail, the process keeps working on Postgres. |
| Publish queue full (1024) | The hint is dropped and counted; the safety timer covers it. |
| More than 1024 tenants watched in one API process | Tenants past the cap get a signal that is never live: their views poll Postgres and skip the cache, as without Sider. |
| Unknown tenant id | The first build answers 404 as before; its subscription is released at once, not kept for the 60 s linger (also on the agent-session stream, unless the tenant already had a successful build). |
| Shutdown | When HTTP shutdown starts, the API ends its shared feeds and subscriptions, so open SSE streams return instead of holding shutdown until its 10 s deadline; a stream request that arrives after that has its connection dropped without a response, so the browser's EventSource reconnects (a non-200 answer would make it give up for good). `Bus.Close` then flushes queued hints in pipelined batches (one round trip per batch) for at most about 500 ms. |

Logging follows state, not traffic: one warning per kind (commands; in the API also
subscriptions) when Sider becomes unreachable, one info line when it recovers, repeats at most
once per 30 s per kind, never one line per request. At startup each process logs one info line
saying Sider is enabled. Tokens are never logged.

## Keys and channels

All keys and channels contain the tenant in its canonical form (`changes.TenantKey`: trimmed, lower
case).

| Name | Kind | Lifetime |
|---|---|---|
| `sutr:changed:<tenant>` | pub/sub channel | nothing is stored; a message exists only while being delivered |
| `sutr:rl:<tenant>:<group>:<window>` | integer counter | TTL = window + slack; set with `NX` before the first `INCR`, so every key expires |

`<group>` is `llm` (`POST /ask`, `/manage`, `/agents/run`, `/agents/manager/goal`, limit
`SUTR_RATE_LLM_PER_MIN`) or `inbox` (`POST /inbox`, limit `SUTR_RATE_INBOX_PER_MIN`). `<window>` is
the index of the current one-minute window (Unix milliseconds divided by the window length).

Rate limits:

- run after `s.auth`, so with API auth enabled (`SUTR_API_KEY`, `SUTR_AUTH_TOKENS` or
  `SUTR_REQUIRE_AUTH`) an unauthenticated caller cannot use up a tenant's quota. With API auth off
  every caller is anonymous: the `llm` limit then counts everyone (it still caps LLM spend, and
  anyone could call those routes anyway);
- for `/inbox`, apply only to verified callers (a valid `X-Hub-Signature-256` HMAC or Bearer
  token). When `/inbox` accepts unverified requests (no `SUTR_WEBHOOK_SECRET`, and auth off or
  `SUTR_ALLOW_UNSIGNED_WEBHOOKS=true`), those requests are neither counted nor limited. In that
  mode `/inbox` does not check a Bearer token at all, so a caller that sends a valid one is not
  counted either: the inbox limit only works with `SUTR_WEBHOOK_SECRET` set, or with auth on and
  unsigned webhooks off;
- answer `429` with `Retry-After` (whole seconds, rounded up) and the JSON body `{"error":"rate limit exceeded"}` (the same shape as every other API error);
- fail open: if Sider is unreachable, slow or erroring, the request is allowed;
- are per tenant, shared by every API process. They are not per user: the API has no stable
  principal id, and the `/inbox` sender is free text;
- use a fixed window, so up to twice the limit can pass across a window boundary.

They sit on top of, and do not replace, the Temporal `LLM_ACTIVITIES_PER_SECOND` cap and the daily
token budget, which stay in Postgres and Temporal.

## The role caveat

The shared feeds and the read cache are keyed by tenant only. That is safe today because no read
handler looks at the caller's role: every role of a tenant gets the same bytes. The tenant check
(`s.auth`) always runs before anything shared is served, so a token for tenant A can never receive
tenant B's data. **If a read endpoint ever returns different data per role, its feed and cache key
must include the role.** The code has a comment saying so where the keys are built.

## The stale-write race and generation counters

The danger with a read cache invalidated by hints is this sequence: a reader starts building a
snapshot, a write commits and its hint arrives, and then the reader stores its (now stale) snapshot
in the cache after the invalidation.

sutr-os avoids it with a per-tenant generation counter:

1. The tenant's `gen` moves on with every change hint, every down and resync event, and every commit
   made by this API process (see below). All
   values come from one hub-wide counter, so a tenant's `gen` only grows, even when its
   subscription is closed after the linger and opened again later.
2. A reader reads `gen` **before** its Postgres queries and stores the result under that `gen`.
3. A cached entry is served only if its `gen` equals the current `gen`, the tenant is live
   (subscription live and bus healthy), and it is younger than 2 s.

If a write commits during the build, its hint bumps `gen`, so the entry stored afterwards is never
served. Hints are published only after the commit, so a build triggered by a hint always sees that
commit. Builds where a secondary query failed (`complete=false`) are still sent to SSE clients, as
before, but never cached.

### Read your own writes

A hint takes a round trip through Sider. So that a `GET /dashboard` right after a `POST` on the same
API process never returns the state from before the write, the API sets `store.Changes` to a sink
that first invalidates in process, synchronously (it moves the tenant's `gen` on, so the cached
entry is no longer served), and only then hands the change to the bus. This happens before the write
handler returns. Writes made elsewhere (the worker, or another API process) reach this process
through the hint, so they show up after the hint's round trip, or at the latest when the 2 s cache
entry expires (5 s safety timer for feeds) if the hint is lost.

## Why `--sync never`

The compose `sider` service runs with `--sync never` (Sider's default is `always`). Sider holds only
change hints, which are never stored, and one-minute rate counters. Nothing in it has to survive a
power loss: Postgres is the source of truth, and the worst case after a power loss is that rate
counters restart for the current minute. A Sider process crash loses nothing even with `never`,
because written data is already in the operating system's page cache.

## Token rule and deployment

- `sider.New` refuses a non-loopback address without a token (`ErrInsecure`). Loopback addresses
  (`localhost`, `127.0.0.0/8`, `::1`) may run without one, for local development.
- The compose service listens on every interface inside the container, so its entrypoint refuses
  to start without `SIDER_AUTH_TOKEN` and it **always** checks the token. The token is passed as an
  environment variable, not as a flag (flags show up in process listings). api and worker receive
  the same value as `SUTR_SIDER_TOKEN`.
- Host binaries that reach the compose sider through `127.0.0.1:4000` still need
  `SUTR_SIDER_TOKEN`. The loopback exemption only lets the client start without a token; it is
  meant for a local sider started without one. Against the compose sider an empty token makes
  every command fail with `NOAUTH`. It is not silent: api and worker log `sider unreachable;
  continuing without it` (`class=auth`), the API also `sider subscriptions down` once a viewer
  connects, and the stack then runs on polling with rate limits open.
- Only the RESP port is published, on the host's loopback (`127.0.0.1:4000`). The HTTP port (4001)
  stays inside the container for the `/ready` healthcheck.
- Traffic is plain TCP unless `SUTR_SIDER_TLS=true` (system roots, server name = host). Across
  machines, use TLS or a private network.
- `SUTR_SIDER_TIMEOUT_MS` covers a whole command, and the first one on a new connection also has
  to connect and authenticate (three round trips, more with TLS). The default of 250 ms suits a
  Sider on the same host or network. On a link slower than about 80 ms per round trip raise it,
  or commands keep timing out and the stack stays on polling.
- api and worker have no `depends_on` on `sider`: they start, and keep working, without it.

```bash
export SIDER_AUTH_TOKEN="$(openssl rand -hex 32)"    # never print it
export SUTR_SIDER_ADDR=sider:4000
docker compose --profile full --profile sider up --build -d

# Or host binaries against the compose sider (same exported token):
docker compose --profile sider up -d sider
SUTR_SIDER_ADDR=127.0.0.1:4000 SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN" ./bin/worker &
SUTR_SIDER_ADDR=127.0.0.1:4000 SUTR_SIDER_TOKEN="$SIDER_AUTH_TOKEN" ./bin/api &
```

There is no published Sider image, so compose builds `sutr-sider:2.2.0` from the `v2.2.0` tag of the
Sider repository.

## Several API processes

Each API process subscribes to the tenants its clients are watching (up to 1024 at once) and builds
each view **once per change per process**, however many clients it serves. With two processes, a
change causes two builds. Built snapshots are intentionally **not** shared between processes through
Sider: they contain names, phone numbers and message bodies, which must not leave Postgres and
process memory.

Rate counters are shared, so a tenant's limit applies across all processes.

## Left out, and why

- **Sharing built snapshots across processes.** They hold PII (see above). One build per process
  per change is cheap enough.
- **Caching Temporal query results.** Session state can change without a Postgres commit, so the
  session stream keeps querying Temporal every second.
- **Publishing from workflow code.** It would break determinism. Activities and the store cover
  every commit.
- **Durable or replayed delivery.** Hints are at most once. A missed hint costs at most one safety
  interval (5 s), and a resync rebuilds everything at once.
- **Per-user or per-sender rate limits, sliding windows, token buckets.** There is no stable
  principal id, and a fixed window is simple, cheap and easy to reason about.
- **Sider in `/healthz`.** Health stays independent of optional dependencies.
- **A published Sider image, Sider TLS in compose, an `.env.example`.** Not needed for the local
  stack; documented here instead.
- **Web app changes.** Event names and JSON are unchanged.

## Tests

```bash
export DATABASE_URL=postgres://sutr:sutr@127.0.0.1:5433/sutr?sslmode=disable
export SIDER_BIN=/path/to/sider     # a Sider 2.2.x binary; else `sider` 2.2.x on PATH; tests skip if neither
go test -race -count=1 ./internal/changes/... ./internal/sider/... ./internal/ledger/... ./internal/api/...
```

The integration tests start Sider on a free loopback port with a temporary data directory and a
random token, then kill and restart it to check the down and resync paths. See VERIFICATION.md for
the load comparison with and without Sider.

## Measured results

Measured on 2026-12-25 on one laptop (Apple Silicon, Postgres 17 and Temporal local, Sider 2.2.0
local with a token, demo schedules off, no LLM key). The same load script ran against the
pre-Sider binaries (`6f8dff9`), this branch with `SUTR_SIDER_ADDR` empty, and this branch with Sider,
one after another on a quiet database. "xact/s" is `xact_commit + xact_rollback` per second for the
sutr database over a 20 s idle window; latency is from the restock response to the first
`/live-stream` frame carrying the new `available_meters`, over 8 restocks per run.

| Setup | Clients | Baseline xact/s | Sider off xact/s | Sider on xact/s | Baseline p50 / p95 | Sider on p50 / p95 |
|---|---|---|---|---|---|---|
| 1 API | 0 | 0.6 | 0.7 | 0.7 | - | - |
| 1 API | 1 | 31.0 | 31.5 | 10.6 | 377 / 717 ms | 80 / 85 ms |
| 1 API | 20 | 321.4 | 321.3 | 7.1 | 503 ms / 1.21 s | 73 / 81 ms |
| 1 API | 100 | 1468.4 | 1464.8 | 6.6 | 598 / 974 ms | 84 / 92 ms |
| 2 APIs | 20 | 356.4 | 356.3 | 16.7 | 450 ms / 1.19 s | 80 / 97 ms |
| 2 APIs | 100 | 1492.2 | 1494.5 | 13.1 | 614 ms / 1.27 s | 87 / 96 ms |
| 1 API, `/agent-stream` | 20 | 123.9 | 123.4 | 3.2 | - | - |

No frame was missed in any run. Sider off matches the baseline within noise. With Sider the idle
load no longer grows with the number of viewers: it is about one build per API process per 5 s
safety interval, plus the session feeds' Temporal-side checks.

Kill and restart (10 clients on two APIs, 12 restocks, Sider SIGKILLed after ~16 s and restarted
12 s later): 0 of 120 frames missed, p50 80 ms, p95 301 ms, max 885 ms (frames during the outage
arrive on the old poll interval). Each API logged one `sider subscriptions down` line (and the one
taking writes one `sider unreachable` line), then `live again` / `reachable again`; those
recovery lines are held back by the 30 s log rate limit. A run right after the restart was back to
p50 78 ms / p95 88 ms.
