# ⚡ CFC v4 — Cloudflare Playground · proxy-egress chat server

A clean rebuild. v3 was a hedged-request race farm with a pre-booted
socket pool — clever, but it leaked, stole frames between users, and
churned every connection every 30 s (full autopsy in `ANALYSIS.md`).
**v4 removes all of it.** One idea, one path, stated egress:

> **every session gets its own proxy egress identity; every request
> gets one fresh provider; nothing is shared; nothing leaks.**

```
 browser /chat · /test            your proxy-miner
        │                         adarshu07-no-plz.hf.space
        │ POST /api/chat                ▲
        │ session_id                     │ /api/proxies (pull + validate)
        ▼                                │
   proxyhub.route(session) ── sticky ──► proxy (or direct, always shown)
        │
        ▼
   CloudflareProvider(proxy=…)  ← one fresh WS session per request
        │
        ▼
   SSE: meta → delta* → done → [DONE]
```

---

## Files

| File | Role |
|---|---|
| **`provider.py`** | The core. Pure-Python Cloudflare Playground WebSocket client (curl_cffi Chrome TLS impersonation) — now **proxy-aware** (`proxy="http://…/socks5://…"`), with request-id matching and cancel-safe close. |
| **`proxyhub.py`** | The proxy layer: miner client · 4-level validator (tcp → tls → ws → chat) · sticky session routing · background validation jobs. |
| **`server.py`** | FastAPI app: `/chat`, `/test` + the API. One provider per request, guaranteed cleanup on disconnect. |
| **`ui/chat.html`** | Modern chat UI — model picker, temp, system prompt, `<think>` blocks, multi-turn (history kept client-side, server stateless). |
| **`ui/test.html`** | Proxy console — pull from miner, validate in parallel (4 levels), pin egress per session, live job progress. |
| **`mock.py`** | Offline Cloudflare-protocol playground (unchanged from v3). |
| **`mock_miner.py`** | Offline stand-in for **your** proxy-miner — identical API shapes. |
| **`mock_proxy.py`** | A real local HTTP+CONNECT proxy — proves the egress chain offline. |
| **`api.py`** | Python SDK (`CFCClient`) for the whole thing. |
| **`models.py`** | Pydantic schemas. |

Removed in v4: `pipeline.py` (race/pool), `main.py`, the 150-panel UI.

---

## How the proxy system works

**“User IP” basis.** The playground expects one browser on one
residential IP. A server IP gets blocked. So v4 gives each *session*
(= each user, keyed by `session_id` stored in the browser's
localStorage) a **sticky egress proxy** from your miner:

- `/test` pulls proxies from the miner (`/api/proxies?sort=delay`).
- Validation runs **in parallel** (16 workers) at 4 levels:
  `tcp` socket opens → `tls` playground HTTPS via proxy → `ws` full
  provider handshake → `chat` one real end-to-end completion
  (level 4 *is* the parallel matrix test).
- Only proxies that passed ≥ `tls` are routable. Failures strike the
  record; 3 strikes quarantines it. Wins heal it.
- `proxyhub.route(session_id)` returns the session's proxy — same one
  every time until it dies or you pin another (`POST /api/session/route`).
- `PROXY_MODE=direct` (or pin `"direct"`) uses the server IP — always
  shown honestly in the UI as `🏠 direct`.

**One provider per request.** No pool, no recycling. A request boots a
fresh `CloudflareProvider` through the routed proxy, streams, and
`close()`s in a `finally` — including on client disconnect (Esc, tab
close). Costs ~0.5–1.5 s handshake, eliminates every v3 bug class
(shared inboxes, frame stealing, zombie threads, leaked sockets).

**Model switching is free** — fresh provider per request means no
stale per-socket model state. Multi-turn works because the browser
sends full history and the provider converts it to the CF wire format.

---

## API

| Endpoint | Method | Description |
|---|---|---|
| `/` | GET | → `/chat` |
| `/chat` · `/test` | GET | the two UIs |
| `/api/health` | GET | mode + proxy stats + miner state |
| `/api/models` | GET | model list (cache-first, degrades to stale/embedded) |
| `/api/chat` | POST | SSE stream — see events below |
| `/api/proxies` | GET | store snapshot (+ `?miner=1` probes the miner) |
| `/api/proxies/refresh` | POST | pull from the miner (filters in body) |
| `/api/proxies/validate` | POST | start parallel validation job `{level, count, only?}` |
| `/api/proxies/validate/{job}` | GET | job progress + results |
| `/api/session/route` | POST | pin session egress `{session_id, proxy: auto\|direct\|url}` |

**SSE events from `/api/chat`:**
`meta` (completion_id, egress proxy/country, model) →
`phase` (connecting) → `delta`* (text; reasoning wrapped in
`<think>…</think>`) → `done` → `[DONE]` (or `error`).

---

## Run

```bash
pip install -r requirements.txt

python server.py                 # LIVE (needs a residential/unblocked IP)
```

Open **http://localhost:8000/chat** — or **/test** to manage proxies.

**Offline demo (no internet needed) — 4 terminals:**

```bash
python mock.py &            # fake playground      :8799
python mock_proxy.py &      # real local proxy     :8801
python mock_miner.py &      # stub of YOUR miner   :8800
CFC_MOCK=1 PROXY_MINER_URL=http://127.0.0.1:8800 python server.py
```

Then open `/test` → **Pull from miner** → **Validate (level: chat)** —
watch `mock_proxy.py` log every connection as egress flows through it —
then chat on `/chat` and see the `🛰 proxy` badge on each reply.

**Use the real miner:**

```bash
PROXY_MINER_URL=https://adarshu07-no-plz.hf.space python server.py
# or the default (same URL) — just run it from a network that can reach hf.space
```

**SDK:**

```python
from api import CFCClient
c = CFCClient()
c.proxies_refresh(country_code="IN")
c.proxies_validate(level="chat", count=10)
for chunk in c.stream("hello", session_id="user-1"):
    print(chunk, end="")     # session "user-1" always exits via the same proxy
```

---

## ⚙️ Environment

| Var | Default | Meaning |
|---|---|---|
| `CFC_HOST` / `CFC_PORT` | `0.0.0.0` / `8000` | bind |
| `CFC_MOCK` | `0` | offline mode (needs the mocks above) |
| `CFC_MODEL` | `@cf/zai-org/glm-4.7-flash` | default model |
| `CFC_STREAM_TIMEOUT` | `300` | hard stream cap (s) |
| `CFC_DEBUG` | `0` | verbose provider logging |
| `PROXY_MINER_URL` | `https://adarshu07-no-plz.hf.space` | your miner |
| `PROXY_MODE` | `auto` | `auto` (proxy if validated ones exist, else direct) · `proxy` (strict — 503 if none) · `direct` |

---

## Design guarantees (what v3 taught us)

1. **No shared providers.** One request = one provider = one thread = one owner.
2. **Client disconnect is a first-class path.** The SSE generator's
   `finally` closes the provider *first* (which unblocks the worker
   thread), then joins it. No zombies, no leaks — verified by test.
3. **Response-id matching.** A provider ignores frames for request ids
   it never sent — stale frames can't corrupt a stream.
4. **`close()` never resurrects.** Closed providers stay dead
   (`ensure_alive` refuses), so cancellation can't spawn ghost reconnects.
5. **Egress is always stated**, never implied — every reply carries its
   egress chip; `/api/health` shows effective mode.
6. **Public proxies are assumed dead until proven alive.** Unvalidated
   proxies are never routed; the miner's own delay numbers are display-only.

## Known limits (honest ones)

- Public proxies are ~90 %+ dead and slow; expect a handful of usable
  ones per hundred validated. The playground also rejects many datacenter
  ASNs — `tls` passes but `ws`/`chat` may not, which is exactly why the
  levels exist. `chat`-level validation is the real truth.
- Riding the playground's private WS protocol remains unofficial —
  Cloudflare can change or block it anytime (see `ANALYSIS.md` §7).
  For production-grade needs use the official Workers AI REST API
  (10k free neurons/day) — this codebase keeps that swap easy:
  replace `provider.py`'s transport, keep everything else.
- The server cannot literally use the *browser's* IP as TCP source —
  sticky per-session proxy egress is the honest equivalent. (True
  client-IP egress would mean running the WS client in the browser
  itself; noted as future work.)

## Test checklist (run it yourself)

- [ ] `mock.py` + `mock_proxy.py` + `mock_miner.py` + `CFC_MOCK=1 server.py`
- [ ] `/test` → pull → validate level `chat` → mock-proxy logs show CONNECTs
- [ ] `/chat` → reply shows `🛰 127.0.0.1:8801` chip + completion id
- [ ] Press Esc mid-stream → server log says “client disconnected — cleaned up”, `/api/health` store stable, process threads stable
- [ ] Kill `mock_proxy.py` → next chat auto-re-routes (sticky re-assignment) or falls to direct in `auto`
- [ ] `PROXY_MODE=proxy` with dead miner → `/api/chat` returns a clear 503
