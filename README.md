# ⚡ CFC — Cloudflare Playground v3 RACE Pipeline

A **15-user parallel chat server** for the real Cloudflare AI Playground.
Pure Python (`curl_cffi` Chrome TLS fingerprint) — **no browser, no Xvfb,
not flask** — FastAPI + uvicorn.

```
cfc/
├── main.py        ★ main modular file — app, pool, pipeline, registry, endpoints, serves UI
├── models.py      ★ pydantic models
├── api.py         ★ programmatic API client (use CFC from your own code)
├── server.py      ★ runner — `python server.py` (uvicorn)
├── pipeline.py    ★ v3 RACE pipeline (fan-out 2 → 4) + provider pool + request registry
├── provider.py    ★ pure-python Cloudflare WS client (curl_cffi)
├── mock.py        ★ offline protocol mock (with [delay:N] test hook)
├── ui/index.html  ★ 15-user grid UI
└── requirements.txt
```

## 🏇 The v3 RACE PIPELINE (hedged requests)

```
User sends request ──▶ completion_id assigned instantly
        │
        ▼
   RACE ×2  ──▶ same cf_agent_use_chat_request sent to 2 WebSockets AT ONCE
        │
        ├─ first response frame within 10s ──▶ WINNER streams to user
        │
        └─ nobody responds in 10s ──▶ ESCALATE RACE ×4 (same request, 4 WS)
                                        └─ first to respond wins
Losers → cancelled (cf_agent_chat_request_cancel) → returned to pool
```

- **Instant session** — 20 WebSockets pre-booted in parallel at startup
  (a request grabs one in ~0ms when hot).
- **Full parallelism** — every user holds its own racing workers; nobody
  waits on anybody.
- **Auto-scale** — pool grows on demand to 150; new spawns race in parallel.
- **Auto-heal** — dead sockets replaced every 30s; warmer refills to min.
- **Cleanup** — on completion the registry entry is removed and ALL
  providers (winner + losers) return to the pool → server stays light.

## 🔌 API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | 15-user chat UI |
| `/api/health` | GET | mode + pool + race config + totals |
| `/api/requests` | GET | live completion registry |
| `/api/models` | GET | available models |
| `/api/chat` | POST | SSE: `completion_id` → `race` → `delta`* → `[DONE]` |

## 📦 api.py (use it from your code)

```python
from api import CFCClient
cfc = CFCClient("http://127.0.0.1:8000")
for chunk in cfc.stream("hello", model="@cf/moonshotai/kimi-k2.5"):
    print(chunk, end="")
```

## 🚀 Run

```bash
cd cfc
pip install -r requirements.txt

python server.py            # LIVE mode (residential IP) — or python main.py
# offline demo:
python mock.py &            # local mock on :8799
CFC_MOCK=1 CFC_PORT=8001 python main.py
```

Open **http://localhost:8000** → 15 panels → hit **⚡ Fire All 15**.

## ⚙️ Env

| Var | Default | Meaning |
|-----|---------|---------|
| `CFC_PORT` / `CFC_HOST` | 8000 / 0.0.0.0 | bind |
| `CFC_POOL_MIN` / `CFC_POOL_MAX` | 20 / 150 | pool sizing |
| `CFC_RACE_LEVELS` | `2,4` | fan-out levels |
| `CFC_FIRST_TOKEN_TIMEOUT` | 10 | seconds before escalation |
| `CFC_MODEL` | `@cf/zai-org/glm-4.7-flash` | default model |
| `CFC_MOCK` | 0 | use offline mock |

## ✅ Verified live (this build)

- **15 users fired simultaneously → 15/15 completed in 6.5s wall**, every
  one raced ×2, each with a unique completion_id.
- **Escalation tested**: `[delay:12]` prompt → raced ×2, no first token in
  10s → escalated ×4 → winner at 12.2s.
- **No leaks**: after a 10-user burst, pool `active=0`, hot back to
  baseline; registry inflight=0, open entries=0.
- **29 models**, streaming with reasoning blocks, auto-heal verified.
