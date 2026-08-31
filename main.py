"""
main.py — CFC main modular file
================================
Builds the FastAPI application: mode detection, provider pool, v3 race
pipeline, request registry, all HTTP endpoints, and serves the 15-user UI.

Run it directly (`python main.py`) or via server.py (`python server.py`).
The UI (ui/index.html) is served at `/` and connects to this API.
"""
import asyncio
import json
import logging
import os
import sys
import threading
import time
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from models import ChatRequest
from pipeline import (ProviderPool, RacePipeline, RequestRegistry,
                      DMODEL, DSYS)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("cfc")

HOST = os.getenv("CFC_HOST", "0.0.0.0")
PORT = int(os.getenv("CFC_PORT", "8000"))
MOCK = os.getenv("CFC_MOCK", "0") in ("1", "true", "yes")
UI_DIR = Path(__file__).resolve().parent / "ui"

# ── mode detection ──────────────────────────────
def _probe() -> str:
    try:
        from curl_cffi import requests as cr
        r = cr.get("https://playground.ai.cloudflare.com",
                   impersonate="chrome", timeout=12)
        if r.status_code == 200:
            return "live"
        t = r.text[:2000].lower()
        if "1050" in t or "access" in t or r.status_code in (403, 1020):
            return "blocked"
        return "blocked"
    except Exception as e:
        log.warning(f"probe: {e}")
        return "error"


def detect_mode() -> str:
    if MOCK:
        log.info("mode=mock (forced)")
        return "mock"
    log.info("probing Cloudflare playground...")
    p = _probe()
    if p == "live":
        log.info("mode=LIVE (real Cloudflare)")
        return "live"
    log.warning("mode=mock-fallback (cloudflare blocked from this IP)")
    return "mock-fallback"


MODE = detect_mode()
MLABEL = {"live": "LIVE", "mock": "OFFLINE DEMO",
          "mock-fallback": "OFFLINE DEMO"}[MODE]
MSRC = {"live": "cloudflare live", "mock": "offline demo",
        "mock-fallback": "offline demo"}[MODE]

if MODE in ("mock", "mock-fallback"):
    os.environ.setdefault(
        "CF_PLAYGROUND_WS_BASE", "ws://127.0.0.1:8799/agents/playground")

# ── singletons ──────────────────────────────────
pool: Optional[ProviderPool] = None
pipeline: Optional[RacePipeline] = None
registry = RequestRegistry()
_models_cache = None
_models_lock = threading.Lock()


# ── models (cached once) ────────────────────────
async def get_models():
    global _models_cache
    if _models_cache is not None:
        return _models_cache
    with _models_lock:
        if _models_cache is not None:
            return _models_cache
        p = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(
                None, lambda: _boot_models_provider()),
            timeout=150)
        _models_cache = p.list_models()
        p.close()
        log.info(f"models cached: {len(_models_cache)}")
        return _models_cache


def _boot_models_provider():
    from provider import CloudflareProvider
    return CloudflareProvider(model=DMODEL, system=DSYS, debug=False,
                              use_cache=True)


# ── SSE helpers ─────────────────────────────────
def sse(kind: str, payload: dict) -> str:
    return "data: " + json.dumps({"kind": kind, **payload},
                                 ensure_ascii=False) + "\n\n"


def sse_done() -> str:
    return "data: [DONE]\n\n"


def sse_err(msg: str) -> str:
    return sse("error", {"message": msg}) + sse_done()


# ── app factory ─────────────────────────────────
def create_app() -> FastAPI:
    global pool, pipeline

    app = FastAPI(title="CFC", version="3.0.0")
    app.add_middleware(CORSMiddleware,
                       allow_origins=["*"], allow_methods=["*"],
                       allow_headers=["*"])

    @app.on_event("startup")
    async def startup():
        global pool, pipeline
        pool = ProviderPool()
        await pool.start()
        pipeline = RacePipeline(pool)

    @app.on_event("shutdown")
    async def shutdown():
        if pool and pool.q:
            while not pool.q.empty():
                try:
                    p = pool.q.get_nowait()
                    p.close()
                except Exception:
                    pass

    # ── endpoints ────────────────────────────────
    @app.get("/", include_in_schema=False)
    async def index():
        f = UI_DIR / "index.html"
        if f.exists():
            return FileResponse(str(f))
        return {"error": "ui missing", "path": str(UI_DIR)}

    @app.get("/api/health")
    async def health():
        return {
            "status": "ok", "mode": MODE, "mode_label": MLABEL,
            "pool": pool.stats if pool else {},
            "pipeline": {
                "race_levels": [int(x) for x in
                                os.getenv("CFC_RACE_LEVELS", "2,4").split(",")],
                "first_token_timeout": float(
                    os.getenv("CFC_FIRST_TOKEN_TIMEOUT", "10")),
            },
            "requests": registry.totals,
            "version": "3.0.0",
        }

    @app.get("/api/requests")
    async def requests_list():
        return {"requests": registry.snapshot(),
                "totals": registry.totals}

    @app.get("/api/models")
    async def list_models():
        try:
            return {"object": "list", "data": await get_models(),
                    "mode": MODE}
        except Exception as e:
            log.error(f"models: {e}")
            raise HTTPException(502, detail=str(e))

    @app.post("/api/chat")
    async def chat(req: ChatRequest):
        if not req.messages:
            raise HTTPException(400, detail="messages empty")
        if pool is None or pipeline is None:
            raise HTTPException(503, detail="not ready")

        cid = registry.create(req.model, client=req.client_id or "ui")

        async def gen():
            try:
                async for frame in pipeline.run(req, cid, registry, sse):
                    yield frame
                yield sse_done()
            except Exception as e:
                registry.finish(cid, ok=False, error=str(e))
                yield sse_err(f"pipeline error: {e}")

        return StreamingResponse(
            gen(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
                "Connection": "keep-alive",
            },
        )

    return app


# expose for uvicorn / server.py
app = create_app()

if __name__ == "__main__":
    import uvicorn
    log.info(f"CFC v3 on http://{HOST}:{PORT} mode={MODE} "
             f"race={os.getenv('CFC_RACE_LEVELS', '2,4')}")
    uvicorn.run(app, host=HOST, port=PORT, log_level="info")
