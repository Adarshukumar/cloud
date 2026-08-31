# CFC Deep Codebase Analysis

> Full audit of every file, how the system works end-to-end, its complexities,
> its limitations, and every defect found — including **live-verified crash-level
> bugs** (reproduced against `mock.py` in this workspace, 2026-08-31).

---

## 1. What this project IS

**CFC** is a self-hosted "free LLM gateway" that talks to the **real Cloudflare AI
Playground** (`playground.ai.cloudflare.com`) using a **reverse-engineered
WebSocket protocol** — the same one the playground website uses in the browser.
It impersonates Chrome at the TLS level (`curl_cffi` → BoringSSL, real JA3/JA4
fingerprint) so Cloudflare's bot protection sees a real-looking browser, then:

- keeps a **pool of pre-connected WebSocket "providers"** (each = one fake playground session),
- fans every user chat request out to **2 providers simultaneously** (RACE),
- **first one to produce a token wins** and streams to the user (hedged requests),
- if neither responds in 10 s → **escalates to 4 providers**,
- losers get `cf_agent_chat_request_cancel`'d, winners recycled,
- exposes it all as a FastAPI server with SSE streaming + a 15-panel load-test UI.

It is essentially a **load-testing harness / proxy farm for an undocumented,
non-public endpoint** — impressive reverse-engineering, but built on sand
(see §7 legal/stability).

### File map (all 11 files read line-by-line)

| File | Lines | Role |
|---|---|---|
| `provider.py` | 973 | Core client: WS transports (curl_cffi primary, websocket-client fallback), protocol handshake, `getModels` RPC, `cf_agent_state` sync, streaming `reasoning-delta`/`text-delta` parser, mid-stream reconnect, model cache. |
| `pipeline.py` | 449 | `RequestRegistry` (telemetry), `ProviderPool` (pre-boot/auto-scale/auto-heal), `RaceWorker` (thread per racer), `RacePipeline` (fan-out 2→4, first-token-wins). |
| `main.py` | 230 | FastAPI app: mode probe (live/blocked/mock), endpoints `/`, `/api/health`, `/api/requests`, `/api/models`, `/api/chat` (SSE). |
| `ui/index.html` | 381 | Grid UI, one chat panel per "user", SSE parsing, `<think>` block rendering, tiny markdown renderer, Fire-All button. |
| `mock.py` | 175 | Offline FastAPI WS server speaking the same CF agent protocol; `[delay:N]` hook to force escalation. |
| `api.py` | 117 | Python SDK client (`CFCClient.stream()`). |
| `models.py` | 23 | Pydantic request schemas. |
| `server.py` | 22 | `uvicorn` runner. |
| `cache/cloudflare_models.json` | — | Cached `getModels` result (64 models, 29 text-gen, fetched 2026-08-21). |
| `requirements.txt` | 6 | Unpinned minimums. |

---

## 2. How it works — the full request lifecycle

```
Browser panel ──POST /api/chat──▶ main.py
                                   │ registry.create() → completion_id
                                   ▼
                            RacePipeline.run()
                                   │
                 ┌── acquire 2 providers from ProviderPool
                 │   (pre-booted WS sessions, ~0 ms when hot)
                 ▼
        RaceWorker(thread #1)   RaceWorker(thread #2)      ← blocking generator
        provider.chat(...)      provider.chat(...)           loops polling the WS inbox
                 │                       │
                 │ each token: run_coroutine_threadsafe(q.put(chunk))
                 ▼                       ▼
             asyncio.Queue            asyncio.Queue
                 └───────────┬───────────┘
                   first w.started == True → WINNER
                             │
             losers: to_thread(w.cancel) → cancel msg + provider.close()
                             │
             winner.q items → SSE `delta` frames → browser
                             │
             finally: pool.release(provider) for ALL workers
                   (clear history, cf_agent_chat_clear, back to queue)
```

**Key protocol details (provider.py):**
1. WS URL: `wss://playground.ai.cloudflare.com/agents/playground/Cloudflare-AI-Playground-{21 rand chars}?_pk={uuid}`.
2. Server sends 3 handshake frames (`cf_agent_identity`, `cf_agent_state`, `cf_agent_mcp_servers`), client replies `cf_agent_stream_resume_request`.
3. Models via RPC `getModels` → cached to `cache/cloudflare_models.json` (6 h TTL).
4. Per-socket state pushed with `cf_agent_state` (model, temperature, maxTokens, system prompt, `authMethod: "provider-key"`).
5. Chat = `cf_agent_use_chat_request` with body `{messages:[{role,parts:[{type:"text",...}],id}], trigger:"submit-message", max_tokens}`.
6. Response frames: nested JSON-in-JSON (`f.body` is a **string** containing `{"type":"reasoning-start"|"reasoning-delta"|"text-delta"|...}`), ending with `done:true`.
7. `maxTokens` is set to the model's **full context window** on model change (kimi-k2.5 → 262 144).

---

## 3. What's genuinely GOOD 👍

- Clean separation: protocol client / pool / pipeline / API / UI are properly layered for a single-author project.
- Hedged requests (RACE) is a real technique (Google does this internally for tail latency); the 2→4 escalation design is sensible *in concept*.
- The fallback chain (curl_cffi → websocket-client; live → mock) and the offline mock with a deterministic `[delay:N]` hook show good testing instincts.
- Mid-stream WS death recovery with exactly **one** reconnect + resend, with `<think>` tag balancing, is thoughtfully done.
- SSE protocol is well-formed (`completion_id` → `race` → `delta`* → `done` → `[DONE]`), registry telemetry is a nice observability touch.
- Double-checked-lock model cache, `run_coroutine_threadsafe` queue bridging (correct direction), `asyncio.to_thread` for cancels.

---

## 4. CRASH-LEVEL BUGS (live-verified in this workspace) 💥

I ran the real stack (`mock.py` + `main.py` in mock mode) and reproduced each of
these. These are not theories.

### BUG 1 — Client disconnect leaks everything and corrupts other users' streams
**Severity: CRITICAL. Reproduced.**

When a user hits Esc / closes the tab mid-request (the UI's own stop button does
this!):

1. **Registry leak** — `main.py gen()`'s `except Exception` never fires for
   `GeneratorExit`/`CancelledError` (they're `BaseException`), so
   `registry.finish()` is never called. *Verified: `inflight` stuck at 1-2 forever,
   `done` never increments, `_reqs` dict grows unboundedly.*
2. **Provider leak** — the pipeline's `finally` release gets cancelled mid-`await`
   (queue full → `q.put` parks → task cancelled). *Verified: pool `active` stuck
   at 2 > 0 forever; real WS sockets orphaned.*
3. **Zombie-thread corruption (the worst part)** — the worker threads from the
   aborted request are *still running* `provider.chat()` when the finally-block
   recycles their provider into the pool. The next user can be handed that same
   provider → **two threads poll one WS inbox**; `recv()` drains everything, so
   the zombie **steals frames belonging to the new user** and drops them into a
   dead queue.
   *Verified: after aborting one `[delay:8]` request, a plain "quick hello" took
   **31.2 seconds** (normal: ~1 s) because its tokens were eaten by a zombie.*
4. **No request-id check** — `provider.chat()` accepts *any*
   `cf_agent_use_chat_response` frame regardless of which request it belongs to,
   which is exactly what makes frame-stealing (above) possible, and can also
   ingest stale late frames from a previous request on a recycled socket.

**Root cause:** providers are recycled by the pipeline's `finally` without any
coordination with the owning `RaceWorker` thread's lifecycle. Fix: join/kill the
worker thread *before* release, check response ids, and catch
`asyncio.CancelledError` in `gen()` to finish the registry entry.

### BUG 2 — Idle sockets die in ~40 s; the "pool" churns 100% of connections every 30 s
**Severity: CRITICAL for the live mode. Reproduced.**

`_CurlTransport` sends **no WebSocket ping/keepalive**. Idle sockets are reaped
by the peer (~20 s ping interval + 20 s timeout). Consequences, all observed:

- Health log while **completely idle**: `health: replaced 8 dead (run=4)`, `replaced 5`, `replaced 8`, `replaced 6`… every 30 s, forever.
- **57 full WS handshakes in ~4 minutes serving ~20 requests** (mock log shows connect/disconnect batches of 8 nonstop).
- The README's headline claims ("instant session", "pre-booted pool", "server stays light") are structurally impossible against the real endpoint: with `POOL_MIN=20` you re-handshake ~20 Chrome-TLS connections **every 30 s just to sit idle** — slow, wasteful, and precisely the kind of traffic pattern that gets an IP fingerprinted and blocked.
- Losers are **destroyed, not returned** (`cancel()` closes the socket; `release()` then sees `_on=False` → `failures++` → `_refill()` boots a replacement). So *every single request* burns ≥1 fresh TLS+WS handshake even when healthy. The `failures` stat is really a "losers executed" counter — misleading telemetry.

**Fix:** send WS pings / an app-level keepalive from the transport, and cancel
losers *without* destroying the socket (the playground protocol clearly supports
`cf_agent_chat_request_cancel` precisely so the socket survives).

### BUG 3 — The math of the UI vs the pool is broken: "Fire All 15" is actually 150
**Severity: HIGH. Verified by inspection + load test.**

- `ui/index.html` sets `USER_COUNT = 150` (title/button/README still say 15).
- 150 requests × race-level 2 = **300 concurrent provider acquisitions**, but
  `POOL_MAX` defaults to **150** and `acquire()` waits only 30 s then throws
  "all providers busy".
- Verified at small scale: 12 concurrent users against `POOL_MAX=8` all completed
  but took **59 s** (vs ~1-2 s each unloaded) — pure queuing. At 150 users the
  majority of panels would error out after 30 s waits while the spawn limiter
  (`_spawning < 16`) and the 0.5 providers/s warmer throttle recovery.
- Bonus cosmetic crash: `COLORS` has 15 entries, so panels 16-150 render
  `style="background:undefined"`.

### BUG 4 — Pool release can deadlock: `await q.put(p)` on a full bounded queue
`ProviderPool.release()` does `await self.q.put(p)` with `maxsize=maxx`. When the
queue is full (health loop just refilled it, or a burst returned everything),
this coroutine parks **forever** — inside the SSE generator's `finally`, so the
response task, the provider, and the socket all hang. It needs
`put_nowait` + overflow close. (Observed indirectly in Bug 1: releases never
completed once `hot == maxsize`.)

### BUG 5 — Escalation dead-end: request can hang ~4+ minutes with zero feedback
If all race levels (2→4) produce no first token, the pipeline picks "best live
worker" — one whose `provider.chat()` is still inside a `timeout_init=240` s
wait — and then blocks on `winner.q.get()` up to `STREAM_TIMEOUT=300` s. During
this the client gets **no bytes for minutes** (no SSE keepalive events), so most
proxies/browsers will kill the connection first (and then Bug 1 triggers).

### BUG 6 — Startup all-or-nothing
`pool.start()` raises `RuntimeError("all providers failed to boot")` if the first
`POOL_MIN` boots all fail → FastAPI startup aborts → server dead. The mode probe
only tests plain **HTTPS** reachability; the **WS endpoint can be blocked while
the probe passes**, so a live-mode server can crash-loop on exactly the networks
where it's needed most. No retry/backoff.

---

## 5. Significant defects & limitations (code-level)

### Concurrency / correctness
- **Blocking calls on the event loop**: `pool.release()` runs `p._push(...)`
  (socket send under lock) directly on the loop thread; `provider._boot`'s
  `time.sleep(0.3/0.15/…)`, `_probe()` (12 s HTTP call) runs at **module import**.
  One slow socket stalls *every* user's SSE stream.
- **Silent token loss**: `RaceWorker._put` = `run_coroutine_threadsafe(...).result(timeout=5)`
  → on timeout the chunk is **dropped** (`except: pass`). Under load, output text
  silently loses pieces. Every token also pays a cross-thread round-trip.
- **`atexit.register(self.close)` per provider** (provider.py) — every provider
  ever created is referenced until process exit → objects (incl. the 64-model
  list each one copies) never GC'd. With Bug 2's churn this grows forever.
- `registry.finish()` double-counts `done` if called twice (guard exists in the
  stream path only), `raced` incremented outside the lock (harmless today,
  fragile tomorrow).
- `_health_loop` drains the whole queue then re-fills it — during that window
  `acquire()` sees "empty" and spawns duplicates; combined with `_warmer`
  (0.5/s) the pool oversizes under load.
- `get_models()` caches **forever once successful** (no TTL re-check) and on
  failure path can take 150 s **per call**, booting a full throwaway WS provider
  just to list models.
- `shutdown` closes only pooled providers — in-flight/active ones and the
  health/warmer tasks are never stopped.

### Protocol / semantics
- **No multi-turn memory in the UI**: every panel message is sent as a single
  `messages:[user]` → `data=` path → history cleared on release. The chat looks
  conversational but each message is standalone. The `messages=` path exists but
  the UI never uses it.
- **`reason_cap = max(max_tokens, 4096)` chars** force-terminates long reasoners
  (qwq-32b, deepseek-r1): deep-thinking answers get silently truncated mid-thought.
- **`maxTokens = full context window`** on any model change (262 144 for
  kimi) — wildly oversized output budget; pooled default is 512 → behavior
  differs by whether the model happens to equal `DMODEL`.
- **Model table drift**: `_SHORT_TO_FULL` is hardcoded and already stale vs the
  cached live list (missing `glm-5.2`, `kimi-k2.6`, `kimi-k2.7-code`,
  `deepseek-v4-*`, `gemma-4-26b`, `qwen3.8-27b`…). Resolution silently falls back.
- **No input validation**: `role` unchecked (unknown roles silently dropped →
  empty-message requests), `max_tokens` accepts negatives/huge values, no size
  cap on message content, no cap on concurrent requests → trivial DoS/mistake vector.
- Stale-cache risk: TTL 6 h, refresh requires a live WS → in mock/blocked mode
  the model list silently freezes or the endpoint 502s.

### Security 🚨
- **Zero auth, `CORS allow_origins=["*"]`, binds `0.0.0.0:8000`** → anyone who
  can reach the host gets a **free unlimited LLM proxy through your residential
  IP**, in your fingerprint. `client_id` is attacker-controlled. No rate limit,
  no request-size limits, no audit log. If this ever runs on a forwarded port or
  a cloud box, it *will* be found and abused.
- SSE error frames leak internal exception strings (`str(e)`) to clients.

### UI (index.html)
- `FIRE_PROMPT+' ('+P.idx+1+')'` — JS left-associativity bug: panels fire
  prompts numbered `"(01)"`, `"(12)"`, `"(23)"`… instead of `(1)`, `(2)`, `(3)`.
- `md()` re-renders the **entire** accumulated buffer per token (`bubble.innerHTML
  = …md(P.buf)…`) → O(n²) DOM work; 150 panels × long answers will freeze the tab.
  It also destroys `<details>` open-state and text selection on every chunk.
- `<think>` parsing assumes the tag never straddles a chunk boundary and that
  model output never literally contains `</think>` — both can silently corrupt
  rendering.
- Hardcoded fallback model list if `/api/models` fails; stats poll every 3 s
  forever even when the tab is hidden.

### Packaging / hygiene
- `requirements.txt` fully unpinned (`curl_cffi>=0.7.0`); tested here against
  0.16.2 and FastAPI 0.141 — the code uses **deprecated**
  `@app.on_event`, `asyncio.get_event_loop()`, and depends on `curl_cffi`
  WebSocket internals that have had real breaking bugs (recv hangs —
  curl_cffi#487; large-send buffer corruption — curl_cffi#569). A version pin +
  lockfile is mandatory for reproducibility.
- DeprecationWarnings spam the logs at startup.
- `README` "Verified live" numbers (15/15 in 6.5 s) cannot survive Bug 2's churn
  + Bug 3's 150-panel fire — they describe a best-case single burst.

---

## 6. Missing pieces (what a real version needs)

1. **Cancellation propagation** — client disconnect must: cancel winner, finish
   registry, recycle-or-close every provider, join every worker thread.
2. **Provider lease/ownership model** — a provider may have exactly one owner;
   release only from the owner after thread join. Fixes Bug 1 entirely.
3. **Keepalive/ping** in the transport (or accept pool churn and stop pre-booting).
4. **Backpressure & limits** — max in-flight per client, message-size caps,
   `max_tokens` clamped to model limits, queue-drop → error frame instead of
   silent loss.
5. **Auth** — even a simple bearer token; bind default to `127.0.0.1`.
6. **Structured retries with backoff** for boot/handshake (Bug 6), plus a real
   health probe that tests the *WS* endpoint.
7. **Tests** — there is not a single automated test; the mock makes them cheap.
8. **Observability** — per-request durations, p95 first-token latency, reconnect
   counters; current `failures` conflates losers with real failures.
9. **Multi-turn sessions** in the UI (the protocol already supports it).
10. **Pinned dependencies + CI.**

---

## 7. The elephant in the room: sustainability & ToS ⚠️

- This uses a **private, undocumented endpoint** of the Cloudflare Playground
  with **TLS impersonation** and **duplicate hedged inference (×2–×4 compute per
  request)** at up to 150-way parallelism. That is unambiguously outside what the
  playground is for; Cloudflare can (a) ban the IP, (b) break the protocol
  silently at any time (it is not a contract), and (c) treat the fingerprint
  spoofing as abuse. The code's own error strings ("error 1050 on some IPs",
  "run from a residential/unblocked IP") show this is already happening.
- **The legitimate equivalent exists**: Cloudflare Workers AI has an official
  REST API with a real free tier — 10 000 neurons/day (~free daily inference
  across the same Llama/Qwen/DeepSeek/Gemma model families), OpenAI-SDK
  compatible, per-model rate limits ~300–1 500 req/min. For ~any practical use,
  swapping `provider.py` for the official API removes the entire
  cat-and-mouse layer *and* Bugs 2/6, while keeping the pool/race architecture
  (which is the actually interesting part of this project).

---

## 8. Priority fix order (if you keep the current architecture)

| # | Fix | Effort | Kills |
|---|---|---|---|
| 1 | Worker-thread lifecycle: join before release + CancelledError handling in `gen()` | M | Bug 1 (all 4 symptoms) |
| 2 | Response `id` matching in `provider.chat()` | S | frame stealing / stale frames |
| 3 | WS ping/keepalive in `_CurlTransport` | S | Bug 2 churn (most of it) |
| 4 | Recycle losers instead of closing (`cancel` msg, keep socket) | S | handshake furnace |
| 5 | `put_nowait`+fallback-close in `release()`; cap `USER_COUNT` to real capacity; fix `COLORS[i%15]` | S | Bugs 3, 4 |
| 6 | Boot retry/backoff + WS-level probe | M | Bug 6 |
| 7 | Auth + localhost default + input validation | S | security hole |
| 8 | Pin deps, lifespan events, tests | M | hygiene |

*Verified on Python 3.11.2, fastapi 0.141.1, uvicorn 0.52.4, curl_cffi 0.16.2,
websocket-client 1.9.1 — mock-mode end-to-end, 2026-08-31.*
