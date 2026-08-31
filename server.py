"""
╔═══════════════════════════════════════════════════════════════╗
║  server.py — CFC v4 · proxy-egress chat server                ║
╚═══════════════════════════════════════════════════════════════╝

THE FLOW (one path, no routing magic)
─────────────────────────────────────
   browser (/chat)                       your miner
       │ POST /api/chat                adarshu07-no-plz.hf.space
       │ session_id ──────┐                 ▲
       ▼                  │                 │ /api/proxies
   proxyhub.route(sid) ───┴── sticky ──► proxy egress
       │  (proxy or direct, always stated)
       ▼
   one fresh CloudflareProvider per request (through that egress)
       ▼
   SSE: meta → delta* → done → [DONE]

WHY ONE PROVIDER PER REQUEST
────────────────────────────
v3 pooled and recycled WebSocket sessions across threads and died of
it (frame stealing, leaks, zombie workers — see ANALYSIS.md). A fresh
provider per request costs one handshake (~0.5-1.5 s) and makes every
bug class impossible by construction: no shared inbox, no recycling,
nothing to cancel wrongly. `close()` is guaranteed in a finally —
including on client disconnect.

RUN
───
    python server.py                 # http://0.0.0.0:8000
    CFC_MOCK=1 python server.py      # offline (needs mock.py + mock_miner.py)
"""

import asyncio
import json
import logging
import os
import sys
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from models import (ChatRequest, MinerRefreshRequest, RouteRequest,
                    ValidateRequest)
from provider import CloudflareProvider, _Cache, normalize_proxy
from proxyhub import ProxyHub

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s",
                    stream=sys.stdout)
log = logging.getLogger("cfc")

HOST = os.getenv("CFC_HOST", "0.0.0.0")
PORT = int(os.getenv("CFC_PORT", "8000"))
MOCK = os.getenv("CFC_MOCK", "0") in ("1", "true", "yes")
DEBUG = os.getenv("CFC_DEBUG", "0") in ("1", "true", "yes")
UI_DIR = Path(__file__).resolve().parent / "ui"

DMODEL = os.getenv("CFC_MODEL", "@cf/zai-org/glm-4.7-flash")
DSYS = os.getenv("CFC_SYSTEM", "You are a helpful assistant.")
STREAM_TIMEOUT = int(os.getenv("CFC_STREAM_TIMEOUT", "300"))

if MOCK:
    os.environ.setdefault("CF_PLAYGROUND_WS_BASE",
                          "ws://127.0.0.1:8799/agents/playground")


# ── mode detection (cached, off the request path) ─────────────
def _probe() -> bool:
    try:
        from curl_cffi import requests as cr
        r = cr.get("https://playground.ai.cloudflare.com",
                   impersonate="chrome", timeout=12)
        return r.status_code == 200
    except Exception as e:
        log.info(f"probe: {e}")
        return False


MODE = "mock" if MOCK else ("live" if _probe() else "mock-fallback")
if MODE != "live":
    os.environ.setdefault("CF_PLAYGROUND_WS_BASE",
                          "ws://127.0.0.1:8799/agents/playground")
    os.environ.setdefault("CF_PLAYGROUND_SITE",
                          "http://127.0.0.1:8799")   # tls-check target
log.info(f"mode={MODE}")

hub = ProxyHub(
    miner_url=os.getenv("PROXY_MINER_URL"),
    mode=os.getenv("PROXY_MODE", "auto"),
    debug=DEBUG,
)


# ── blocking→async bridge with guaranteed cleanup ─────────────
_DONE = object()


class Bridge:
    """Run a blocking generator inside a worker thread and expose it as
    an async generator. On consumer cancel/close the provider is closed
    first (which unblocks the thread), then the thread is joined."""

    def __init__(self, factory):
        self.factory = factory          # () -> (provider, generator)
        self.provider = None
        self.thread = None

    async def run(self):
        loop = asyncio.get_running_loop()
        q: asyncio.Queue = asyncio.Queue(maxsize=2048)
        bridge = self

        def _work():
            prov = None
            try:
                prov, gen = bridge.factory()
                bridge.provider = prov
                for chunk in gen:
                    fut = asyncio.run_coroutine_threadsafe(q.put(chunk), loop)
                    fut.result(timeout=10)     # backpressure bound
                asyncio.run_coroutine_threadsafe(
                    q.put(_DONE), loop).result(timeout=10)
            except Exception as e:
                try:
                    asyncio.run_coroutine_threadsafe(
                        q.put(e), loop).result(timeout=10)
                except Exception:
                    pass
            finally:
                if prov is not None:
                    try:
                        prov.close()
                    except Exception:
                        pass

        self.thread = threading.Thread(target=_work, daemon=True,
                                       name="cf-chat")
        self.thread.start()
        try:
            while True:
                item = await q.get()
                if item is _DONE:
                    return
                if isinstance(item, asyncio.CancelledError):
                    raise item
                if isinstance(item, Exception):
                    raise item
                yield item
        finally:
            # consumer gone (disconnect/abort/finish): tear the
            # provider down first so the worker thread exits fast.
            prov, self.provider = self.provider, None
            if prov is not None:
                try:
                    await asyncio.to_thread(prov.close)
                except Exception:
                    pass
            if self.thread and self.thread.is_alive():
                await asyncio.to_thread(self.thread.join, 3.0)


# ── SSE helpers ───────────────────────────────────────────────
def sse(kind: str, payload: dict) -> str:
    return "data: " + json.dumps({"kind": kind, **payload},
                                 ensure_ascii=False) + "\n\n"


SSE_HEADERS = {"Cache-Control": "no-cache",
               "X-Accel-Buffering": "no",
               "Connection": "keep-alive"}


# ── models (cache-first, boot-on-miss, always-degrade) ────────
_models_cache: list = None
_models_lock = asyncio.Lock()

_FALLBACK_MODELS = [
    "@cf/zai-org/glm-4.7-flash", "@cf/zai-org/glm-5.2",
    "@cf/moonshotai/kimi-k2.5", "@cf/moonshotai/kimi-k2.6",
    "@cf/moonshotai/kimi-k2.7-code",
    "@cf/openai/gpt-oss-120b", "@cf/openai/gpt-oss-20b",
    "@cf/meta/llama-3.3-70b-instruct-fp8-fast",
    "@cf/meta/llama-4-scout-17b-16e-instruct",
    "@cf/qwen/qwq-32b", "@cf/qwen/qwen3-30b-a3b-fp8",
    "@cf/deepseek-ai/deepseek-r1-distill-qwen-32b",
    "@cf/deepseek-ai/deepseek-v4-flash-0731",
    "@cf/mistralai/mistral-small-3.1-24b-instruct",
    "@cf/google/gemma-3-12b-it", "@cf/nvidia/nemotron-3-120b-a12b",
]


async def get_models() -> list:
    global _models_cache
    if _models_cache is not None:
        return _models_cache
    async with _models_lock:
        if _models_cache is not None:
            return _models_cache

        cached = _Cache.load()           # fresh?
        source = "cache"
        if cached is None:
            def _boot():
                rec = None
                try:
                    rec = hub.pick()     # best validated proxy, if any
                except Exception:
                    pass
                p = CloudflareProvider(
                    model=DMODEL, system=DSYS, debug=DEBUG,
                    proxy=rec.url if rec else None, use_cache=True)
                try:
                    return p.list_models()
                finally:
                    p.close()
            try:
                loop = asyncio.get_running_loop()
                models = await asyncio.wait_for(
                    loop.run_in_executor(None, _boot), timeout=60)
                if models:
                    _models_cache = models
                    return _models_cache
            except Exception as e:
                log.warning(f"models boot failed: {e}")

        stale = _Cache.load_any()        # even stale
        if stale:
            from provider import CloudflareProvider as _P
            _models_cache = _P._text_gen(stale) and [
                {"name": m.get("name", ""),
                 "short": m.get("name", "").rsplit("/", 1)[-1],
                 "context": 0, "active": False}
                for m in _P._text_gen(stale)]
            source = "stale-cache"
            return _models_cache

        _models_cache = [{"name": n, "short": n.rsplit("/", 1)[-1],
                          "context": 0, "active": n == DMODEL}
                         for n in _FALLBACK_MODELS]
        return _models_cache


# ── app ───────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info(f"CFC v4 up · mode={MODE} · miner={hub.miner.base} · "
             f"proxy-mode={hub.mode}")
    yield


app = FastAPI(title="CFC", version="4.0.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"],
                   allow_methods=["*"], allow_headers=["*"])


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/chat")


@app.get("/chat", include_in_schema=False)
async def chat_page():
    f = UI_DIR / "chat.html"
    if not f.exists():
        raise HTTPException(404, "ui/chat.html missing")
    return FileResponse(f)


@app.get("/test", include_in_schema=False)
async def test_page():
    f = UI_DIR / "test.html"
    if not f.exists():
        raise HTTPException(404, "ui/test.html missing")
    return FileResponse(f)


# ── info endpoints ────────────────────────────────────────────
@app.get("/api/health")
async def health():
    return {"status": "ok", "version": "4.0.0", "mode": MODE,
            "model_default": DMODEL,
            "proxy": hub.stats(),
            "models_cached": _models_cache is not None}


@app.get("/api/models")
async def models():
    try:
        return {"object": "list", "data": await get_models(),
                "mode": MODE}
    except Exception as e:
        raise HTTPException(502, detail=str(e))


# ── proxy endpoints (used by /test and power users) ───────────
@app.get("/api/proxies")
async def proxies(session_id: str = None, miner: int = 0):
    out = {"store": hub.snapshot(), "stats": hub.stats()}
    if session_id:
        out["assignment"] = hub.assignment(session_id)
    if miner:
        loop = asyncio.get_running_loop()
        out["miner"] = await loop.run_in_executor(None, hub.miner.probe)
        try:
            out["miner_stats"] = await loop.run_in_executor(
                None, hub.miner.stats)
        except Exception as e:
            out["miner_stats"] = {"error": str(e)[:200]}
    return out


@app.post("/api/proxies/refresh")
async def proxies_refresh(req: MinerRefreshRequest):
    loop = asyncio.get_running_loop()
    try:
        res = await asyncio.wait_for(loop.run_in_executor(
            None, lambda: hub.refresh(
                protocol=req.protocol, country_code=req.country_code,
                anonymity=req.anonymity, source=req.source, q=req.q,
                limit=req.limit, sort=req.sort, order=req.order)),
            timeout=60)
        return {"ok": True, **res}
    except asyncio.TimeoutError:
        raise HTTPException(504, "miner request timed out")
    except Exception as e:
        raise HTTPException(502, f"miner unreachable: {e}")


@app.post("/api/proxies/validate")
async def proxies_validate(req: ValidateRequest):
    level = req.level.lower()
    if level not in ("tcp", "tls", "ws", "chat"):
        raise HTTPException(400, "level must be tcp|tls|ws|chat")

    if req.only:
        targets = [normalize_proxy(u) for u in req.only
                   if normalize_proxy(u)]
        targets = [u for u in targets if u]
        # adopt unknown proxies into the store
        for u in targets:
            with hub._lock:
                if u not in hub._proxies:
                    from proxyhub import ProxyRecord
                    ip, port = u.split("://")[1].split(":")
                    hub._proxies[u] = ProxyRecord(
                        url=u, ip=ip, port=int(port))
    else:
        ranked = hub._ranked()
        known = {r.url for r in ranked}
        fresh = [r for r in hub.snapshot()
                 if r["url"] not in known
                 and r["state"] not in ("quarantined",)]
        # validate new ones first, then re-check known-good
        order = ([r["url"] for r in fresh[:req.count]]
                 + [r.url for r in ranked[:req.count]])
        targets = order[:req.count]

    if not targets:
        raise HTTPException(400, "no proxies in store — refresh first")

    def check(url: str):
        with hub._lock:
            rec = hub._proxies.get(url)
        if rec is None:
            return {"proxy": url, "ok": False, "error": "not in store"}
        return hub.validator.check(rec, level=level)

    jid = hub.jobs.submit("validate", targets, check, level)
    return {"ok": True, "job_id": jid, "total": len(targets),
            "level": level}


@app.get("/api/proxies/validate/{jid}")
async def validate_job(jid: str):
    job = hub.jobs.get(jid)
    if job is None:
        raise HTTPException(404, "unknown job id")
    return job.to_dict()


@app.get("/api/proxies/validate")
async def validate_jobs_list():
    return {"jobs": hub.jobs.list_jobs()}


@app.post("/api/session/route")
async def session_route(req: RouteRequest):
    rec = hub.route(req.session_id, prefer=req.proxy)
    a = hub.assignment(req.session_id)
    a["ok"] = True
    return a


# ── chat (SSE) ────────────────────────────────────────────────
@app.post("/api/chat")
async def chat(req: ChatRequest):
    if not req.messages:
        raise HTTPException(400, "messages empty")

    sid = req.session_id or f"sess-{uuid.uuid4().hex[:10]}"

    # 1) decide egress (sticky per session)
    try:
        rec = hub.route(sid, prefer=req.proxy)
    except Exception as e:
        raise HTTPException(503, detail=str(e))
    egress = {"mode": "proxy" if rec else "direct",
              "proxy": rec.url if rec else None,
              "country": rec.country_code if rec else None,
              "level": rec.level if rec else None,
              "proxy_latency_ms": rec.latency_ms if rec else None}
    proxy_url = rec.url if rec else None
    cid = f"cmpl-{int(time.time()*1000)}-{uuid.uuid4().hex[:8]}"

    msgs = [{"role": m.role, "content": m.content} for m in req.messages]

    def factory():
        p = CloudflareProvider(
            model=req.model or DMODEL,
            system=req.system or DSYS,
            temperature=req.temperature,
            max_tokens=req.max_tokens,
            proxy=proxy_url, debug=DEBUG, use_cache=True)

        def gen():
            if len(msgs) == 1 and msgs[0]["role"] == "user":
                yield from p.chat(data=msgs[0]["content"])
            else:
                yield from p.chat(messages=msgs)

        return p, gen()

    async def sse_gen():
        chars = 0
        t0 = time.time()
        ok = False
        yield sse("meta", {"completion_id": cid, "session_id": sid,
                           "egress": egress, "model": req.model})
        yield sse("phase", {"phase": "connecting"})
        try:
            bridge = Bridge(factory)
            async for chunk in bridge.run():
                if chunk:
                    chars += len(chunk)
                    yield sse("delta", {"text": chunk})
            ok = True
            hub.report_success(sid)
            yield sse("done", {"chars": chars,
                               "seconds": round(time.time() - t0, 2)})
        except asyncio.CancelledError:
            log.info(f"[{cid}] client disconnected — cleaned up")
            hub.report_failure(sid) if not ok else None
            raise
        except Exception as e:
            log.warning(f"[{cid}] failed via {egress['mode']}: {e}")
            if not ok:
                hub.report_failure(sid, str(e))
            yield sse("error", {"message": str(e)[:300]})
            yield sse("done", {"chars": chars, "error": True})
        yield "data: [DONE]\n\n"

    return StreamingResponse(sse_gen(),
                             media_type="text/event-stream",
                             headers=SSE_HEADERS)


if __name__ == "__main__":
    import uvicorn
    log.info(f"CFC v4 on http://{HOST}:{PORT} · /chat · /test")
    uvicorn.run(app, host=HOST, port=PORT, log_level="info")
