"""
╔═══════════════════════════════════════════════════════════════╗
║  proxyhub.py — CFC proxy layer                                ║
║  miner client · validator · sticky session routing · jobs     ║
╚═══════════════════════════════════════════════════════════════╝

WHY
---
The Cloudflare Playground is meant to be used by one browser on one
residential IP. A server hammering it from a datacenter IP gets blocked
(error 1050 / 403). The proxy layer gives every *session* (≈ every user)
its own egress identity:

    session ──sticky──► proxy ──► playground

If the miner is disabled/unreachable the hub falls back to `direct`
mode (server's own IP) and says so everywhere — nothing hidden.

COMPONENTS
----------
MinerClient   thin HTTP client for the proxy-miner API
              (https://github.com/Adarshukumar/RepopoxRev → proxy-miner)
Validator     4-level health check per proxy:
                tcp   — can we open a socket?
                tls   — HTTPS GET to the playground through the proxy
                ws    — full provider boot (handshake + models)
                chat  — one tiny end-to-end completion
ProxyHub      the registry: store + sticky assignments + rotation
JobRunner     background validation jobs with live progress (for /test)

RULES
-----
• a proxy is only handed to a session after it passed at least `tls`
• failures demote a proxy; 3 strikes → quarantined
• assignments are sticky (same user ⇒ same egress IP) until the proxy
  dies or the user pins a different one
"""

import asyncio
import concurrent.futures
import json
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field, asdict
from typing import Optional

DEFAULT_MINER = "https://adarshu07-no-plz.hf.space"

_DELAY_RE = re.compile(r"([\d.]+)")


# ─────────────────────────────────────────────
# Miner client
# ─────────────────────────────────────────────
class MinerClient:
    """Read-only client for the proxy-miner server API."""

    def __init__(self, base_url: str = None, timeout: float = 20):
        self.base = (base_url or DEFAULT_MINER).rstrip("/")
        self.timeout = timeout
        self.last_error: Optional[str] = None
        self.last_ok: Optional[float] = None

    def _get(self, path: str, params: dict = None) -> dict:
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(
                {k: v for k, v in params.items() if v})
        try:
            with urllib.request.urlopen(url, timeout=self.timeout) as r:
                out = json.loads(r.read())
            self.last_ok = time.time()
            self.last_error = None
            return out
        except Exception as e:
            self.last_error = f"{type(e).__name__}: {e}"[:200]
            raise

    # endpoints -----------------------------------------------------
    def proxies(self, protocol=None, country_code=None, anonymity=None,
                source=None, q=None, sort="delay", order="asc",
                limit=100, offset=0) -> dict:
        return self._get("/api/proxies", dict(
            protocol=protocol, country_code=country_code,
            anonymity=anonymity, source=source, q=q,
            sort=sort, order=order, limit=limit, offset=offset))

    def raw(self, **params) -> str:
        url = self.base + "/api/proxies/raw"
        if params:
            url += "?" + urllib.parse.urlencode(
                {k: v for k, v in params.items() if v})
        with urllib.request.urlopen(url, timeout=self.timeout) as r:
            return r.read().decode()

    def stats(self) -> dict:
        return self._get("/api/stats")

    def health(self) -> dict:
        return self._get("/api/health")

    def probe(self) -> dict:
        """Best-effort reachability check (never raises)."""
        try:
            h = self.health()
            return {"reachable": True, "url": self.base,
                    "db_count": h.get("db", {}).get("count"),
                    "uptime_seconds": h.get("uptime_seconds")}
        except Exception as e:
            return {"reachable": False, "url": self.base,
                    "error": self.last_error or str(e)}


def _delay_ms(v) -> Optional[int]:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    m = _DELAY_RE.search(str(v))
    return int(float(m.group(1))) if m else None


# ─────────────────────────────────────────────
# Proxy record (our runtime view of one proxy)
# ─────────────────────────────────────────────
@dataclass
class ProxyRecord:
    url: str                        # "http://1.2.3.4:8080" (full scheme)
    ip: str = ""
    port: int = 0
    protocols: list = field(default_factory=list)
    country: str = ""
    country_code: str = ""
    city: str = ""
    anonymity: str = ""
    source: str = ""
    miner_delay_ms: Optional[int] = None

    # runtime health (ours, not the miner's)
    state: str = "unknown"          # unknown|ok|weak|dead|quarantined
    level: str = "-"                # highest level passed: tcp|tls|ws|chat
    latency_ms: Optional[int] = None
    wins: int = 0
    fails: int = 0
    last_error: str = ""
    checked_at: Optional[float] = None
    updated_at: Optional[float] = None
    pinned: bool = False            # user pinned it from /test

    def strike(self, err: str):
        self.fails += 1
        self.last_error = (err or "")[:160]
        self.checked_at = time.time()
        if self.fails >= 3:
            self.state = "quarantined"
        elif self.state == "ok":
            self.state = "weak"

    def reward(self, level: str, latency_ms=None):
        self.wins += 1
        self.fails = 0
        self.level = level
        # only proxies that tunnel to the site (≥ tls) are routable
        self.state = "ok" if level in ("tls", "ws", "chat") else "weak"
        self.last_error = ""
        self.checked_at = time.time()
        self.updated_at = self.checked_at
        if latency_ms is not None:
            self.latency_ms = latency_ms

    def to_dict(self) -> dict:
        return asdict(self)


# ─────────────────────────────────────────────
# Validator — 4 levels
# ─────────────────────────────────────────────
class Validator:
    LEVELS = ("tcp", "tls", "ws", "chat")

    def __init__(self, playground_site: str,
                 playground_ws_base: str,
                 debug: bool = False):
        self.site = playground_site
        self.ws_base = playground_ws_base
        self.debug = debug

    # level: tcp -----------------------------------------------------
    def check_tcp(self, rec: ProxyRecord, timeout=6) -> dict:
        import socket
        t0 = time.time()
        try:
            with socket.create_connection((rec.ip, rec.port), timeout=timeout):
                ms = int((time.time() - t0) * 1000)
            rec.reward("tcp", ms)
            return {"ok": True, "level": "tcp", "latency_ms": ms}
        except Exception as e:
            rec.strike(f"tcp: {e}")
            return {"ok": False, "level": "tcp",
                    "error": f"{type(e).__name__}: {e}"[:160]}

    # level: tls — HTTPS GET to the playground through the proxy
    def check_tls(self, rec: ProxyRecord, timeout=15) -> dict:
        from curl_cffi import requests as cr
        t0 = time.time()
        try:
            r = cr.get(self.site, impersonate="chrome",
                       proxy=rec.url, timeout=timeout,
                       allow_redirects=True)
            ms = int((time.time() - t0) * 1000)
            body_head = r.text[:2000] if r.status_code == 200 else ""
            blocked = (r.status_code in (403, 1020, 503)
                       or "1050" in body_head or "Access denied" in body_head)
            if not blocked:
                # any HTTP answer proves the proxy tunnels to the site
                rec.reward("tls", ms)
                return {"ok": True, "level": "tls", "latency_ms": ms,
                        "status": r.status_code}
            rec.strike(f"tls: blocked (HTTP {r.status_code})")
            return {"ok": False, "level": "tls",
                    "error": f"blocked by site (HTTP {r.status_code})"}
        except Exception as e:
            rec.strike(f"tls: {e}")
            return {"ok": False, "level": "tls",
                    "error": f"{type(e).__name__}: {str(e)[:120]}"}

    # level: ws — full provider boot through the proxy
    def check_ws(self, rec: ProxyRecord) -> dict:
        from provider import CloudflareProvider
        t0 = time.time()
        p = None
        try:
            p = CloudflareProvider(proxy=rec.url, debug=self.debug,
                                   use_cache=True)
            ms = int((time.time() - t0) * 1000)
            n_models = len(p._chat_models)
            rec.reward("ws", ms)
            return {"ok": True, "level": "ws", "latency_ms": ms,
                    "models": n_models}
        except Exception as e:
            rec.strike(f"ws: {e}")
            return {"ok": False, "level": "ws",
                    "error": f"{type(e).__name__}: {str(e)[:120]}"}
        finally:
            if p:
                try:
                    p.close()
                except Exception:
                    pass

    # level: chat — end-to-end completion through the proxy
    def check_chat(self, rec: ProxyRecord, prompt="Say OK") -> dict:
        from provider import CloudflareProvider
        t0 = time.time()
        p = None
        try:
            p = CloudflareProvider(proxy=rec.url, debug=self.debug,
                                   use_cache=True)
            out = []
            for chunk in p.chat(data=prompt, max_tokens=2048):
                out.append(chunk)
            text = "".join(out)
            ms = int((time.time() - t0) * 1000)
            bad = text.startswith(("[Timeout", "[Connection lost",
                                   "[Error"))
            if text and not bad:
                rec.reward("chat", ms)
                return {"ok": True, "level": "chat", "latency_ms": ms,
                        "reply": text.strip()[:120]}
            rec.strike(f"chat: {text[:80] or 'empty'}")
            return {"ok": False, "level": "chat",
                    "error": (text or "empty")[:120]}
        except Exception as e:
            rec.strike(f"chat: {e}")
            return {"ok": False, "level": "chat",
                    "error": f"{type(e).__name__}: {str(e)[:120]}"}
        finally:
            if p:
                try:
                    p.close()
                except Exception:
                    pass

    def check(self, rec: ProxyRecord, level: str = "tls") -> dict:
        """Run up to `level`, stopping at first failure."""
        result = {"proxy": rec.url, "results": []}
        for lv in self.LEVELS:
            if self.LEVELS.index(lv) > self.LEVELS.index(level):
                break
            fn = getattr(self, f"check_{lv}")
            r = fn(rec)
            result["results"].append(r)
            if not r.get("ok"):
                result["ok"] = False
                result["failed_at"] = lv
                result["error"] = r.get("error")
                break
            # surface useful extras (status / models / reply) to the top
            for k in ("status", "models", "reply"):
                if k in r:
                    result[k] = r[k]
        else:
            result["ok"] = True
        result["state"] = rec.state
        result["latency_ms"] = rec.latency_ms
        return result


# ─────────────────────────────────────────────
# Background job runner (for /test)
# ─────────────────────────────────────────────
@dataclass
class Job:
    id: str
    kind: str                       # validate
    level: str
    total: int
    done: int = 0
    ok: int = 0
    failed: int = 0
    state: str = "running"          # running|finished|error
    created_at: float = field(default_factory=time.time)
    finished_at: float = 0.0
    results: list = field(default_factory=list)
    error: str = ""

    def to_dict(self, include_results=True) -> dict:
        d = {"id": self.id, "kind": self.kind, "level": self.level,
             "total": self.total, "done": self.done, "ok": self.ok,
             "failed": self.failed, "state": self.state,
             "created_at": self.created_at,
             "finished_at": self.finished_at or None,
             "error": self.error or None}
        if include_results:
            d["results"] = self.results
        return d


class JobRunner:
    def __init__(self, max_workers: int = 16):
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="validate")
        self._jobs: dict[str, Job] = {}
        self._lock = threading.Lock()

    def submit(self, kind: str, items: list, fn, level: str) -> str:
        jid = f"job-{uuid.uuid4().hex[:8]}"
        job = Job(id=jid, kind=kind, level=level, total=len(items))
        with self._lock:
            self._jobs[jid] = job
            # keep the last 20 jobs
            for old in list(self._jobs)[:-20]:
                self._jobs.pop(old, None)

        def _work(item):
            try:
                out = fn(item)
            except Exception as e:
                out = {"ok": False, "error": f"{type(e).__name__}: {e}"}
            with self._lock:
                job.done += 1
                if out.get("ok"):
                    job.ok += 1
                else:
                    job.failed += 1
                job.results.append(out)
            return out

        def _drive():
            try:
                list(self._pool.map(_work, items))
            except Exception as e:
                job.error = str(e)[:200]
                job.state = "error"
                return
            job.state = "finished"
            job.finished_at = time.time()

        threading.Thread(target=_drive, daemon=True,
                         name=f"job-{jid}").start()
        return jid

    def get(self, jid: str) -> Optional[Job]:
        with self._lock:
            return self._jobs.get(jid)

    def list_jobs(self) -> list[dict]:
        with self._lock:
            return [j.to_dict(include_results=False)
                    for j in self._jobs.values()]


# ─────────────────────────────────────────────
# The hub
# ─────────────────────────────────────────────
class ProxyHub:
    def __init__(self, miner_url: str = None, mode: str = "auto",
                 max_store: int = 400, debug: bool = False):
        from provider import _site, _ws_base
        self.miner = MinerClient(miner_url)
        self.mode = mode                      # auto | proxy | direct
        self.max_store = max_store
        self.validator = Validator(_site(), _ws_base(), debug=debug)
        self.jobs = JobRunner()

        self._proxies: dict[str, ProxyRecord] = {}   # url → record
        self._sessions: dict[str, dict] = {}         # sid → assignment
        self._lock = threading.RLock()
        self.last_sync: Optional[float] = None
        self.last_sync_error: str = ""

    # ── miner → store ────────────────────────────────
    def refresh(self, protocol=None, country_code=None, anonymity=None,
                source=None, q=None, limit=100, sort="delay",
                order="asc") -> dict:
        data = self.miner.proxies(protocol=protocol,
                                  country_code=country_code,
                                  anonymity=anonymity, source=source,
                                  q=q, limit=limit, sort=sort, order=order)
        rows = data.get("proxies", [])
        added, updated = 0, 0
        with self._lock:
            for row in rows:
                url = _row_to_url(row)
                if not url:
                    continue
                rec = self._proxies.get(url)
                if rec:
                    rec.protocols = row.get("protocols") or rec.protocols
                    rec.country = row.get("country") or rec.country
                    rec.country_code = (row.get("country_code")
                                        or rec.country_code)
                    rec.anonymity = row.get("anonymity") or rec.anonymity
                    rec.miner_delay_ms = _delay_ms(row.get("delay"))
                    updated += 1
                else:
                    if len(self._proxies) >= self.max_store:
                        break
                    self._proxies[url] = ProxyRecord(
                        url=url,
                        ip=row.get("ip", ""),
                        port=int(row.get("port") or 0),
                        protocols=row.get("protocols") or [],
                        country=row.get("country") or "",
                        country_code=row.get("country_code") or "",
                        city=row.get("city") or "",
                        anonymity=row.get("anonymity") or "",
                        source=row.get("source") or "",
                        miner_delay_ms=_delay_ms(row.get("delay")))
                    added += 1
            self.last_sync = time.time()
            self.last_sync_error = ""
        return {"added": added, "updated": updated,
                "miner_total": data.get("total_available"),
                "store_size": len(self._proxies)}

    # ── selection / routing ──────────────────────────
    def _ranked(self) -> list[ProxyRecord]:
        """Healthy proxies, best first (ok > weak, chat > ws > tls,
        lower latency first, recent checks first)."""
        def key(r: ProxyRecord):
            lvl = Validator.LEVELS.index(r.level) if r.level in \
                Validator.LEVELS else -1
            return (0 if r.state == "ok" else 1,
                    -lvl,
                    r.latency_ms if r.latency_ms is not None else 99999,
                    -(r.checked_at or 0))
        with self._lock:
            pool = [r for r in self._proxies.values()
                    if r.state != "quarantined"
                    and r.level in ("tls", "ws", "chat")]  # routable only
            return sorted(pool, key=key)

    def pick(self) -> Optional[ProxyRecord]:
        ranked = self._ranked()
        if not ranked:
            return None
        # spread load: round-robin over the top 5
        top = ranked[:5]
        return top[int(time.time() * 7) % len(top)]

    def route(self, session_id: str,
              prefer: str = None) -> Optional[ProxyRecord]:
        """Sticky routing: same session keeps its egress proxy.
        `prefer` = explicit proxy URL pin (or 'direct'/'auto')."""
        with self._lock:
            cur = self._sessions.get(session_id)

            if prefer == "direct":
                self._sessions[session_id] = {
                    "proxy": None, "mode": "direct", "pinned": True,
                    "at": time.time()}
                return None
            if prefer and prefer != "auto":
                url = prefer if "://" in prefer else f"http://{prefer}"
                rec = self._proxies.get(url)
                if rec is None:            # unknown proxy → adopt it
                    rec = ProxyRecord(url=url, state="ok", level="pin")
                    self._proxies[url] = rec
                rec.pinned = True
                self._sessions[session_id] = {
                    "proxy": url, "mode": "proxy", "pinned": True,
                    "at": time.time()}
                return rec

            if cur and cur.get("pinned"):
                if cur.get("proxy") is None:
                    return None
                rec = self._proxies.get(cur["proxy"])
                if rec and rec.state != "quarantined":
                    return rec
                # pinned proxy died → fall through to re-pick

            if self.mode == "direct":
                self._sessions[session_id] = {
                    "proxy": None, "mode": "direct", "pinned": False,
                    "at": time.time()}
                return None

            # existing sticky assignment still healthy?
            if cur and cur.get("proxy"):
                rec = self._proxies.get(cur["proxy"])
                if rec and rec.state not in ("quarantined", "dead"):
                    return rec

            if self.mode == "proxy":
                rec = self.pick()
                if rec is None:
                    raise RuntimeError(
                        "proxy mode but no validated proxy available — "
                        "run a validation on /test first")
            else:  # auto
                rec = self.pick()

            self._sessions[session_id] = {
                "proxy": rec.url if rec else None,
                "mode": "proxy" if rec else "direct",
                "pinned": False, "at": time.time()}
            return rec

    def report_failure(self, session_id: str, error: str = ""):
        """A chat through this session's proxy failed. Connect-level
        failures (refused/timeout/tunnel) mean the proxy is dead →
        quarantine immediately; stream-level hiccups just strike."""
        with self._lock:
            cur = self._sessions.get(session_id)
            if not cur or not cur.get("proxy"):
                return
            rec = self._proxies.get(cur["proxy"])
            if rec and not rec.pinned:
                fatal = any(k in (error or "").lower() for k in
                            ("timed out", "timeout", "refused",
                             "proxy connect failed", "tunnel",
                             "ssl", "handshake"))
                if fatal:
                    rec.fails = max(rec.fails, 3)
                    rec.strike(f"fatal: {error[:80]}")
                else:
                    rec.strike("chat request failed")
                self._sessions.pop(session_id, None)   # force re-route

    def report_success(self, session_id: str):
        with self._lock:
            cur = self._sessions.get(session_id)
            if cur and cur.get("proxy"):
                rec = self._proxies.get(cur["proxy"])
                if rec:
                    rec.wins += 1

    # ── introspection ────────────────────────────────
    def snapshot(self) -> list[dict]:
        with self._lock:
            recs = sorted(self._proxies.values(),
                          key=lambda r: (r.state != "ok",
                                         -(r.latency_ms or 99999)))
            return [r.to_dict() for r in recs]

    def assignment(self, session_id: str) -> dict:
        with self._lock:
            a = self._sessions.get(session_id)
            out = {"session_id": session_id, "mode": self._effective_mode(),
                   "proxy": None, "pinned": False}
            if a:
                out.update({"proxy": a.get("proxy"),
                            "pinned": a.get("pinned", False),
                            "mode": a.get("mode")})
                rec = self._proxies.get(a.get("proxy") or "")
                if rec:
                    out["country"] = rec.country_code
                    out["latency_ms"] = rec.latency_ms
                    out["level"] = rec.level
            return out

    def _effective_mode(self) -> str:
        if self.mode == "direct":
            return "direct"
        with self._lock:
            if self.mode == "proxy":
                return "proxy"
            return "proxy" if self._ranked() else "direct"

    def stats(self) -> dict:
        with self._lock:
            by_state = {}
            for r in self._proxies.values():
                by_state[r.state] = by_state.get(r.state, 0) + 1
            return {
                "mode": self.mode, "effective_mode": self._effective_mode(),
                "store": len(self._proxies), "sessions": len(self._sessions),
                "by_state": by_state,
                "validated_ok": by_state.get("ok", 0),
                "last_sync": self.last_sync,
                "last_sync_error": self.last_sync_error,
                "miner": {"url": self.miner.base,
                          "reachable": self.miner.last_ok is not None,
                          "last_error": self.miner.last_error},
            }


def _row_to_url(row: dict) -> Optional[str]:
    """Miner row → proxy URL usable by curl. Prefer HTTP(S) CONNECT
    capable protocols, then SOCKS5, then SOCKS4."""
    ip = row.get("ip")
    port = row.get("port")
    if not ip or not port:
        return None
    protos = [p.upper() for p in (row.get("protocols") or [])]
    if any(p in protos for p in ("HTTPS", "HTTP")):
        scheme = "http"            # CONNECT-capable
    elif "SOCKS5" in protos:
        scheme = "socks5"
    elif "SOCKS4" in protos:
        scheme = "socks4"
    else:
        scheme = "http"
    return f"{scheme}://{ip}:{port}"
