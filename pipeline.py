"""
pipeline.py — CFC v3 RACE PIPELINE
==================================
Hedged-request execution for the Cloudflare AI Playground.

HOW IT WORKS:
  1. A user request is fanned out to RACE_LEVELS[0] (default 2) WebSocket
     providers AT THE SAME TIME — the exact same cf_agent_use_chat_request
     is sent on every one of them.
  2. The first provider that produces ANY response frame (start / reasoning
     / text delta) becomes the WINNER. Its stream is forwarded to the user.
  3. If no provider has produced a first frame within FIRST_TOKEN_TIMEOUT
     seconds (default 10), the pipeline escalates: it spawns more workers
     up to the next level (4), racing the SAME request on all of them.
  4. Losers are cancelled (cf_agent_chat_request_cancel) and returned to
     the pool — the server stays light.
  5. Every request gets a completion_id immediately; a registry tracks
     live progress and cleans up on finish.
"""
import asyncio
import json
import logging
import os
import threading
import time
import uuid
from typing import AsyncGenerator, Optional

from models import ChatRequest
from provider import CloudflareProvider

log = logging.getLogger("cfc")

DMODEL = os.getenv("CFC_MODEL", "@cf/zai-org/glm-4.7-flash")
DSYS = os.getenv("CFC_SYSTEM",
                  "You are a helpful assistant. Answer concisely. Be brief.")
POOL_MIN = int(os.getenv("CFC_POOL_MIN", "20"))
POOL_MAX = int(os.getenv("CFC_POOL_MAX", "150"))
RACE_LEVELS = [int(x) for x in os.getenv("CFC_RACE_LEVELS", "2,4").split(",")]
FIRST_TOKEN_TIMEOUT = float(os.getenv("CFC_FIRST_TOKEN_TIMEOUT", "10"))
STREAM_TIMEOUT = int(os.getenv("CFC_STREAM_TIMEOUT", "300"))
DEBUG = os.getenv("CFC_DEBUG", "0") in ("1", "true", "yes")


# ─────────────────────────────────────────────
# REQUEST REGISTRY  (completion ids + telemetry)
# ─────────────────────────────────────────────
class RequestRegistry:
    def __init__(self):
        self._reqs: dict[str, dict] = {}
        self._lock = threading.Lock()
        self.total = 0
        self.done = 0
        self.failed = 0
        self.raced = 0          # requests that used >1 worker

    def create(self, model: str, client: str = "") -> str:
        cid = f"cmpl-{int(time.time()*1000)}-{uuid.uuid4().hex[:8]}"
        with self._lock:
            self.total += 1
            self._reqs[cid] = {
                "completion_id": cid, "model": model, "client": client,
                "state": "queued", "fanout": 1, "level": 1,
                "created_at": time.time(), "started_at": None,
                "finished_at": None, "chars": 0, "error": None,
            }
        return cid

    def start(self, cid: str, fanout: int = 1, level: int = 1):
        with self._lock:
            r = self._reqs.get(cid)
            if r:
                r["state"] = "streaming"
                r["fanout"] = fanout
                r["level"] = level
                r["started_at"] = time.time()

    def tick(self, cid: str, n: int = 1):
        with self._lock:
            r = self._reqs.get(cid)
            if r:
                r["chars"] += n

    def finish(self, cid: str, ok: bool = True, error: str = None):
        with self._lock:
            self.done += 1
            if not ok:
                self.failed += 1
            r = self._reqs.pop(cid, None)
            if r is None:
                return
            r["state"] = "done" if ok else "error"
            r["finished_at"] = time.time()
            r["error"] = error
            r["dur_s"] = round(
                (r["finished_at"] - (r["started_at"] or r["created_at"])), 2)

    def snapshot(self) -> list[dict]:
        with self._lock:
            out = []
            for r in list(self._reqs.values())[-60:]:
                out.append({k: (round(v, 2) if isinstance(v, float) else v)
                            for k, v in r.items()})
            return out

    @property
    def totals(self) -> dict:
        with self._lock:
            return {"total": self.total, "done": self.done,
                    "failed": self.failed, "inflight": len(self._reqs),
                    "raced": self.raced}


# ─────────────────────────────────────────────
# PROVIDER POOL  (pre-booted, auto-scale, auto-heal)
# ─────────────────────────────────────────────
class ProviderPool:
    def __init__(self, minn=POOL_MIN, maxx=POOL_MAX):
        self.minn = minn
        self.maxx = maxx
        self.q: asyncio.Queue = None
        self.created = 0
        self.released = 0
        self.active = 0
        self.failures = 0
        self._spawning = 0
        self._health_runs = 0
        self._lock = asyncio.Lock()

    async def start(self):
        self.q = asyncio.Queue(maxsize=self.maxx)
        log.info(f"pre-booting {self.minn} providers in parallel...")
        t0 = time.time()
        self._spawning = self.minn
        results = await asyncio.gather(
            *[self._boot() for _ in range(self.minn)],
            return_exceptions=True)
        ok = 0
        for r in results:
            if isinstance(r, CloudflareProvider):
                await self.q.put(r)
                ok += 1
            else:
                self.failures += 1
                log.warning(f"boot fail: {str(r)[:90]}")
        self._spawning = 0
        if ok == 0:
            raise RuntimeError("all providers failed to boot")
        log.info(f"pool ready: {ok}/{self.minn} in {time.time()-t0:.1f}s")
        asyncio.create_task(self._health_loop())
        asyncio.create_task(self._warmer())

    async def _boot(self):
        def _create():
            return CloudflareProvider(
                model=DMODEL, system=DSYS, debug=DEBUG,
                use_cache=True, max_tokens=512,
                timeout_init=240, timeout_idle=45)
        p = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(None, _create),
            timeout=150)
        self.created += 1
        return p

    async def acquire(self, wait_s: float = 30) -> CloudflareProvider:
        if self.q is None:
            raise RuntimeError("pool not started")
        if not self.q.empty():
            p = self.q.get_nowait()
            self.active += 1
            return p
        async with self._lock:
            can_grow = (self.created - self.released) < self.maxx
            spawn = can_grow and self._spawning < 16
            if spawn:
                self._spawning += 1
        if spawn:
            try:
                p = await self._boot()
                self._spawning -= 1
                self.active += 1
                return p
            except Exception as e:
                self._spawning -= 1
                raise RuntimeError(f"spawn failed: {e}")
        try:
            p = await asyncio.wait_for(self.q.get(), timeout=wait_s)
            self.active += 1
            return p
        except asyncio.TimeoutError:
            raise RuntimeError("all providers busy")

    async def release(self, p: CloudflareProvider):
        self.active -= 1
        self.released += 1
        if not p._on:
            p.close()
            self.failures += 1
            asyncio.create_task(self._refill())
            return
        p.clear_history()
        try:
            if (hasattr(p._transport, "send") and p._transport
                    and p._transport.alive):
                p._push({"type": "cf_agent_chat_clear"})
                await asyncio.sleep(0.15)
                p._pull()
        except Exception:
            pass
        p.touch()
        await self.q.put(p)

    async def _refill(self):
        try:
            p = await self._boot()
            await self.q.put(p)
        except Exception as e:
            log.warning(f"refill: {e}")

    async def _warmer(self):
        while True:
            await asyncio.sleep(2)
            qs = self.q.qsize()
            if qs < self.minn and (self.created - self.released) < self.maxx:
                asyncio.create_task(self._refill())

    async def _health_loop(self):
        while True:
            await asyncio.sleep(30)
            self._health_runs += 1
            live = []
            replaced = 0
            while not self.q.empty():
                try:
                    p = self.q.get_nowait()
                    if p._on and getattr(p._transport, "alive", False):
                        live.append(p)
                    else:
                        p.close()
                        replaced += 1
                except asyncio.QueueEmpty:
                    break
            for p in live:
                await self.q.put(p)
            if replaced:
                log.info(f"health: replaced {replaced} dead "
                         f"(run={self._health_runs})")
                for _ in range(replaced):
                    asyncio.create_task(self._refill())

    @property
    def stats(self) -> dict:
        qs = self.q.qsize() if self.q else 0
        return {
            "hot": qs, "active": self.active, "created": self.created,
            "released": self.released, "failures": self.failures,
            "min": self.minn, "max": self.maxx,
            "health_runs": self._health_runs,
        }


# ─────────────────────────────────────────────
# RACE WORKER  (one provider racing one request)
# ─────────────────────────────────────────────
class RaceWorker:
    def __init__(self, provider: CloudflareProvider, kw: dict, loop):
        self.provider = provider
        self.kw = kw
        self.loop = loop
        self.q: asyncio.Queue = asyncio.Queue(maxsize=2048)
        self.first_frame_time: Optional[float] = None
        self.started = False
        self.error: Optional[str] = None
        self._thread: Optional[threading.Thread] = None

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        try:
            for chunk in self.provider.chat(**self.kw):
                self._put(chunk)
                if self.first_frame_time is None:
                    self.first_frame_time = time.time()
                    self.started = True
        except Exception as e:
            self.error = str(e)
            self._put(e)
        finally:
            self._put(None)

    def _put(self, item):
        try:
            asyncio.run_coroutine_threadsafe(
                self.q.put(item), self.loop).result(timeout=5)
        except Exception:
            pass

    def cancel(self):
        """Cancel generation on this worker's WS + close provider."""
        try:
            if (getattr(self.provider, "_transport", None)
                    and self.provider._transport.alive):
                self.provider._push({"type": "cf_agent_chat_request_cancel"})
        except Exception:
            pass
        try:
            self.provider.close()
        except Exception:
            pass


# ─────────────────────────────────────────────
# RACE PIPELINE  (v3: fan-out 2 → 4, first-wins)
# ─────────────────────────────────────────────
class RacePipeline:
    def __init__(self, pool: ProviderPool):
        self.pool = pool
        self.levels = RACE_LEVELS
        self.first_to = FIRST_TOKEN_TIMEOUT

    def build_kwargs(self, req: ChatRequest) -> dict:
        msgs = [{"role": m.role, "content": m.content} for m in req.messages]
        kw = {"model": req.model, "temperature": req.temperature}
        if len(msgs) == 1 and msgs[0]["role"] == "user":
            kw["data"] = msgs[0]["content"]
        else:
            kw["messages"] = msgs
        if req.system:
            kw["system"] = req.system
        if req.max_tokens:
            kw["max_tokens"] = req.max_tokens
        return kw

    async def run(self, req: ChatRequest, cid: str,
                  registry: RequestRegistry,
                  emit) -> AsyncGenerator[str, None]:
        """
        Race a request across fan-out workers. `emit` is an async callable
        used to push SSE frames to the client (kind, payload).
        Returns an async generator yielding SSE-ready strings.
        """
        loop = asyncio.get_event_loop()
        kw = self.build_kwargs(req)
        workers: list[RaceWorker] = []
        winner: Optional[RaceWorker] = None
        level_idx = 0
        t_race_start = time.time()

        yield emit("completion_id", {"id": cid})
        yield emit("race", {"fanout": 0, "level": 0, "phase": "starting"})

        try:
            # ── escalation loop: 2 → 4 (→ ...) ─────────────
            while winner is None and level_idx < len(self.levels):
                target = self.levels[level_idx]
                # spawn up to target workers (new ones only)
                while len(workers) < target:
                    try:
                        provider = await self.pool.acquire()
                    except Exception as e:
                        yield emit("error", {"message": f"no provider: {e}"})
                        raise
                    w = RaceWorker(provider, kw, loop)
                    w.start()
                    workers.append(w)
                fanout_now = len(workers)
                yield emit("race", {"fanout": fanout_now,
                                    "level": level_idx + 1,
                                    "phase": "racing"})
                log.info(f"[{cid}] racing ×{fanout_now} (level "
                         f"{level_idx + 1})")

                # wait for first frame up to timeout
                waited = 0.0
                while waited < self.first_to:
                    for w in workers:
                        if w.started:
                            winner = w
                            break
                    if winner is not None:
                        break
                    await asyncio.sleep(0.05)
                    waited += 0.05
                level_idx += 1

            # if nobody started after all levels, pick best live worker
            if winner is None:
                for w in workers:
                    if w.error is None:
                        winner = w
                        break
            if winner is None:
                errs = "; ".join(w.error for w in workers if w.error) or "unknown"
                registry.finish(cid, ok=False, error=f"all workers failed: {errs}")
                yield emit("error", {"message": f"all race workers failed ({errs})"})
                return

            # announce the race result
            race_s = round(time.time() - t_race_start, 2)
            yield emit("race", {"fanout": len(workers), "level": level_idx,
                                "phase": "won", "winner_s": race_s})
            registry.raced += 1 if len(workers) > 1 else 0
            registry.start(cid, fanout=len(workers), level=level_idx)

            # ── cancel losers ─────────────────────────────
            for w in workers:
                if w is not winner:
                    await asyncio.to_thread(w.cancel)

            # ── stream the winner ─────────────────────────
            finished = False

            def _finish(ok=True, error=None):
                nonlocal finished
                if not finished:
                    finished = True
                    registry.finish(cid, ok=ok, error=error)

            try:
                while True:
                    item = await asyncio.wait_for(
                        winner.q.get(), timeout=STREAM_TIMEOUT)
                    if item is None:
                        _finish(ok=True)
                        yield emit("done", {})
                        break
                    if isinstance(item, Exception):
                        _finish(ok=False, error=str(item))
                        yield emit("error", {"message": str(item)})
                        break
                    if item:
                        registry.tick(cid, len(item))
                        yield emit("delta", {"text": item})
            except asyncio.TimeoutError:
                _finish(ok=False, error="stream timeout")
                yield emit("error", {"message": "Stream timed out"})
            finally:
                _finish(ok=True)

        finally:
            # return EVERY worker's provider to the pool (winner + losers)
            for w in workers:
                try:
                    await self.pool.release(w.provider)
                except Exception:
                    pass
