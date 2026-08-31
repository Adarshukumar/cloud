"""
╔═══════════════════════════════════════════════════════════════╗
║  provider.py — CFC core · pure-Python Cloudflare Playground   ║
║  WS client with per-connection egress (proxy) support         ║
╚═══════════════════════════════════════════════════════════════╝

WHAT THIS IS
------------
The single protocol client everything else is built on. It speaks the
Cloudflare AI Playground agent WebSocket protocol:

    connect  → wss://playground.ai.cloudflare.com/agents/playground/<sid>?_pk=<uuid>
    handshake← cf_agent_identity / cf_agent_state / cf_agent_mcp_servers
    →        cf_agent_stream_resume_request
    models   ↔ rpc getModels            (cached 6h in cache/cloudflare_models.json)
    state    → cf_agent_state           (model, temperature, system, maxTokens)
    chat     → cf_agent_use_chat_request
             ← cf_agent_use_chat_response {body(str): reasoning/text deltas}
    cancel   → cf_agent_chat_request_cancel
    clear    → cf_agent_chat_clear

EGRESS / PROXY (new in this build)
----------------------------------
`CloudflareProvider(proxy="http://1.2.3.4:8080")` routes the whole
WebSocket (TLS + handshake + chat) through that proxy via curl_cffi's
native `proxy=` support (HTTP/HTTPS + SOCKS4/SOCKS5). `proxy=None`
connects directly from the machine's own IP. Every provider instance is
a single fresh session — create one per request, `close()` it after.
No pooling, no shared state, nothing to leak.

DESIGN RULES
------------
• one provider = one WebSocket = one session = one owner (no recycling)
• request-id matching: response frames for an older request id are ignored
• blocking generator (`chat()`) — run it in a worker thread (see server.py)
"""

import json
import os
import random
import string
import sys
import threading
import time
import uuid
import weakref
from pathlib import Path
from typing import Generator, Optional

# ── dependencies ───────────────────────────────────────────────
try:
    from curl_cffi import WebSocket as CurlWebSocket
    _HAS_CURL = True
except Exception as _e:  # pragma: no cover
    _HAS_CURL = False
    print(f"[provider] ⚠ curl_cffi unavailable: {_e}", file=sys.stderr)

try:
    import websocket as _ws_client
    _HAS_WS_CLIENT = True
except Exception:
    _HAS_WS_CLIENT = False


# ── config / constants ─────────────────────────────────────────
def _site() -> str:
    return os.environ.get("CF_PLAYGROUND_SITE",
                          "https://playground.ai.cloudflare.com")


def _ws_base() -> str:
    return os.environ.get(
        "CF_PLAYGROUND_WS_BASE",
        "wss://playground.ai.cloudflare.com/agents/playground")

_CACHE = Path(__file__).resolve().parent / "cache"
_MFILE = _CACHE / "cloudflare_models.json"

_CHARS = string.ascii_letters + string.digits
_LOWER = string.ascii_lowercase + string.digits

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
       "AppleWebKit/537.36 (KHTML, like Gecko) "
       "Chrome/136.0.0.0 Safari/537.36")

_CACHE_TTL = 6 * 3600
_WS_TIMEOUT = 20            # connect timeout (s)


# ── model table (short → full) ─────────────────────────────────
_SHORT_TO_FULL: dict[str, str] = {
    "gpt-oss-120b": "@cf/openai/gpt-oss-120b",
    "gpt-oss-20b": "@cf/openai/gpt-oss-20b",
    "qwen1.5-0.5b-chat": "@cf/qwen/qwen1.5-0.5b-chat",
    "qwen1.5-1.8b-chat": "@cf/qwen/qwen1.5-1.8b-chat",
    "qwen1.5-7b-chat-awq": "@cf/qwen/qwen1.5-7b-chat-awq",
    "qwen1.5-14b-chat-awq": "@cf/qwen/qwen1.5-14b-chat-awq",
    "qwen2.5-coder-32b-instruct": "@cf/qwen/qwen2.5-coder-32b-instruct",
    "qwq-32b": "@cf/qwen/qwq-32b",
    "qwen3-30b-a3b-fp8": "@cf/qwen/qwen3-30b-a3b-fp8",
    "qwen3.8-27b": "@cf/qwen/qwen3.8-27b",
    "gemma-2b-it-lora": "@cf/google/gemma-2b-it-lora",
    "gemma-7b-it-lora": "@cf/google/gemma-7b-it-lora",
    "gemma-3-12b-it": "@cf/google/gemma-3-12b-it",
    "gemma-4-26b-a4b-it": "@cf/google/gemma-4-26b-a4b-it",
    "gemma-7b-it": "@hf/google/gemma-7b-it",
    "starling-lm-7b-beta": "@hf/nexusflow/starling-lm-7b-beta",
    "llama-3-8b-instruct": "@cf/meta/llama-3-8b-instruct",
    "llama-3-8b-instruct-awq": "@cf/meta/llama-3-8b-instruct-awq",
    "llama-3.2-3b-instruct": "@cf/meta/llama-3.2-3b-instruct",
    "llama-3.2-1b-instruct": "@cf/meta/llama-3.2-1b-instruct",
    "llama-3.2-11b-vision-instruct": "@cf/meta/llama-3.2-11b-vision-instruct",
    "llama-3.3-70b-instruct-fp8-fast": "@cf/meta/llama-3.3-70b-instruct-fp8-fast",
    "llama-3.1-8b-instruct-fp8": "@cf/meta/llama-3.1-8b-instruct-fp8",
    "llama-3.1-8b-instruct-awq": "@cf/meta/llama-3.1-8b-instruct-awq",
    "llama-3.1-70b-instruct": "@cf/meta/llama-3.1-70b-instruct",
    "llama-4-scout-17b-16e-instruct": "@cf/meta/llama-4-scout-17b-16e-instruct",
    "llama-2-7b-chat-fp16": "@cf/meta/llama-2-7b-chat-fp16",
    "llama-2-7b-chat-int8": "@cf/meta/llama-2-7b-chat-int8",
    "llama-2-7b-chat-hf-lora": "@cf/meta-llama/llama-2-7b-chat-hf-lora",
    "llama-guard-3-8b": "@cf/meta/llama-guard-3-8b",
    "mistral-7b-instruct-v0.1": "@cf/mistral/mistral-7b-instruct-v0.1",
    "mistral-7b-instruct-v0.2-lora": "@cf/mistral/mistral-7b-instruct-v0.2-lora",
    "mistral-7b-instruct-v0.2": "@hf/mistral/mistral-7b-instruct-v0.2",
    "mistral-7b-instruct-v0.1-awq": "@hf/thebloke/mistral-7b-instruct-v0.1-awq",
    "mistral-small-3.1-24b-instruct": "@cf/mistralai/mistral-small-3.1-24b-instruct",
    "deepseek-r1-distill-qwen-32b": "@cf/deepseek-ai/deepseek-r1-distill-qwen-32b",
    "deepseek-v4-flash-0731": "@cf/deepseek-ai/deepseek-v4-flash-0731",
    "deepseek-v4-pro-0813": "@cf/deepseek-ai/deepseek-v4-pro-0813",
    "deepseek-math-7b-instruct": "@cf/deepseek-ai/deepseek-math-7b-instruct",
    "tinyllama-1.1b-chat-v1.0": "@cf/tinyllama/tinyllama-1.1b-chat-v1.0",
    "falcon-7b-instruct": "@cf/tiiuae/falcon-7b-instruct",
    "hermes-2-pro-mistral-7b": "@hf/nousresearch/hermes-2-pro-mistral-7b",
    "openchat-3.5-0106": "@cf/openchat/openchat-3.5-0106",
    "zephyr-7b-beta-awq": "@hf/thebloke/zephyr-7b-beta-awq",
    "phi-2": "@cf/microsoft/phi-2",
    "nemotron-3-120b-a12b": "@cf/nvidia/nemotron-3-120b-a12b",
    "gemma-sea-lion-v4-27b-it": "@cf/aisingapore/gemma-sea-lion-v4-27b-it",
    "glm-4.7-flash": "@cf/zai-org/glm-4.7-flash",
    "glm-5.2": "@cf/zai-org/glm-5.2",
    "granite-4.0-h-micro": "@cf/ibm-granite/granite-4.0-h-micro",
    "kimi-k2.5": "@cf/moonshotai/kimi-k2.5",
    "kimi-k2.6": "@cf/moonshotai/kimi-k2.6",
    "kimi-k2.7-code": "@cf/moonshotai/kimi-k2.7-code",
}


# ── small helpers ──────────────────────────────────────────────
def _rid(n=8):
    return "".join(random.choices(_CHARS, k=n))


def _rid_lower(n=9):
    return "".join(random.choices(_LOWER, k=n))


def _make_sid():
    return "Cloudflare-AI-Playground-" + _rid(21)


def _make_ws_url(sid, pk):
    return f"{_ws_base()}/{sid}?_pk={pk}"


def _asst_id():
    return f"assistant_{int(time.time()*1000)}_{_rid_lower(9)}"


def _resolve_model(name: str) -> str:
    if not name:
        return name
    if name.startswith(("@cf/", "@hf/")):
        return name
    return _SHORT_TO_FULL.get(name, name)


def normalize_proxy(p: Optional[str]) -> Optional[str]:
    """Accept '1.2.3.4:8080', 'http://...', 'socks5://...' → full proxy URL."""
    if not p:
        return None
    p = p.strip()
    if not p or p.lower() in ("direct", "none", "-"):
        return None
    if "://" in p:
        return p
    proto = "socks5" if ":1080" in p or ":10808" in p else "http"
    return f"{proto}://{p}"


# ── wire-format builders ───────────────────────────────────────
class _Conv:
    @staticmethod
    def to_cf(msgs):
        sys_p, out = "", []
        for m in msgs:
            r, c = m.get("role", ""), m.get("content", "")
            if r == "system":
                sys_p = c
            elif r == "user":
                out.append({"role": "user",
                            "parts": [{"type": "text", "text": c}],
                            "id": _rid(16)})
            elif r == "assistant":
                out.append({"id": _asst_id(), "role": "assistant",
                            "parts": [{"type": "step-start"},
                                      {"type": "text", "text": c,
                                       "state": "done"}]})
        return sys_p, out

    @staticmethod
    def to_openai(cf_msgs, system=""):
        out = [{"role": "system", "content": system}] if system else []
        for m in cf_msgs:
            t = next((p.get("text", "") for p in m.get("parts", [])
                      if p.get("type") == "text"), "")
            if m.get("role") in ("user", "assistant") and t:
                out.append({"role": m["role"], "content": t})
        return out


class _Build:
    @staticmethod
    def req(msgs, max_tokens=None):
        body = {"messages": msgs, "trigger": "submit-message"}
        if max_tokens:
            body["max_tokens"] = max_tokens
        return {"id": _rid(8),
                "init": {"method": "POST",
                         "body": json.dumps(body, ensure_ascii=False)},
                "type": "cf_agent_use_chat_request"}


# ── model cache (TTL'd JSON) ───────────────────────────────────
class _Cache:
    @staticmethod
    def save(models):
        _CACHE.mkdir(parents=True, exist_ok=True)
        _MFILE.write_text(json.dumps(
            {"ts": time.time(),
             "ts_human": time.strftime("%Y-%m-%d %H:%M:%S"),
             "models": models}, indent=2, ensure_ascii=False))

    @staticmethod
    def load(ttl: int = _CACHE_TTL):
        if not _MFILE.exists():
            return None
        try:
            data = json.loads(_MFILE.read_text())
            if ttl and time.time() - data.get("ts", 0) > ttl:
                return None
            return data.get("models")
        except Exception:
            return None

    @staticmethod
    def load_any():
        """Even stale — last-resort fallback so the UI still has models."""
        return _Cache.load(ttl=0)


# ── transports ─────────────────────────────────────────────────
class _CurlTransport:
    """Primary transport — curl_cffi WebSocket, Chrome TLS impersonation,
    native proxy support (http/https/socks4/socks5)."""

    def __init__(self, debug=False, proxy: Optional[str] = None):
        self._ws = None
        self._thread = None
        self._inbox: list[str] = []
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._running = False
        self._debug = debug
        self._proxy = proxy

    def _on_message(self, ws, message):
        with self._lock:
            self._inbox.append(message)

    def _on_error(self, ws, exc):
        if self._debug:
            print(f"[transport] ⚠ ws error: {exc}", file=sys.stderr)

    def _on_close(self, ws, code, reason):
        if self._debug:
            print(f"[transport] ws closed: {code} {reason}", file=sys.stderr)
        self._running = False

    def connect(self, url: str) -> bool:
        if not _HAS_CURL:
            raise RuntimeError("curl_cffi not installed")
        opened = threading.Event()

        def _on_open(ws):
            opened.set()

        ws = CurlWebSocket(on_open=_on_open,
                           on_message=self._on_message,
                           on_error=self._on_error,
                           on_close=self._on_close)

        headers = {"User-Agent": _UA,
                   "Origin": _site(),
                   "Accept": "*/*",
                   "Accept-Language": "en-US,en;q=0.9",
                   "Sec-WebSocket-Version": "13"}

        def _run():
            kw = dict(impersonate="chrome",   # real Chrome TLS/JA3/JA4
                      headers=headers,
                      timeout=_WS_TIMEOUT,
                      default_headers=True)
            if self._proxy:
                kw["proxy"] = self._proxy      # ← egress through proxy
            try:
                ws.run_forever(url, **kw)
            except Exception as e:
                if self._debug:
                    print(f"[transport] run_forever: {e}", file=sys.stderr)
            finally:
                self._running = False

        self._ws = ws
        self._running = True
        self._thread = threading.Thread(target=_run, daemon=True,
                                        name="cf-ws")
        self._thread.start()

        if not opened.wait(_WS_TIMEOUT):
            self._running = False
            try:
                ws.close()
            except Exception:
                pass
            raise ConnectionError(
                f"WebSocket connect timed out"
                + (f" via proxy {self._proxy}" if self._proxy else ""))
        return True

    def send(self, data: str) -> bool:
        if not self._ws or self._ws.closed:
            return False
        try:
            with self._send_lock:
                self._ws.send_str(data)
            return True
        except Exception as e:
            if self._debug:
                print(f"[transport] send error: {e}", file=sys.stderr)
            return False

    def recv(self) -> list[str]:
        with self._lock:
            msgs = self._inbox[:]
            self._inbox.clear()
        return msgs

    @property
    def alive(self) -> bool:
        try:
            return bool(self._ws and not self._ws.closed and self._running)
        except Exception:
            return False

    def close(self):
        self._running = False
        if self._ws:
            try:
                self._ws.close()
            except Exception:
                pass
            self._ws = None
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=3)
        self._thread = None


class _WsClientTransport:
    """Fallback — plain websocket-client (direct connections only)."""

    def __init__(self, debug=False):
        self._ws = None
        self._inbox: list[str] = []
        self._lock = threading.Lock()
        self._running = False
        self._thread = None
        self._debug = debug

    def connect(self, url: str) -> bool:
        if not _HAS_WS_CLIENT:
            raise RuntimeError("websocket-client not installed")
        self._ws = _ws_client.WebSocket()
        self._ws.connect(url, origin=_site(),
                         header=[f"User-Agent: {_UA}"],
                         timeout=_WS_TIMEOUT)
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return True

    def _loop(self):
        self._ws.settimeout(0.05)
        while self._running:
            try:
                data = self._ws.recv()
                if data:
                    with self._lock:
                        self._inbox.append(data)
            except _ws_client.WebSocketTimeoutException:
                continue
            except Exception:
                self._running = False
                break

    def send(self, data: str) -> bool:
        try:
            if self._ws and self._ws.connected:
                self._ws.send(data)
                return True
        except Exception:
            pass
        return False

    def recv(self) -> list[str]:
        with self._lock:
            msgs = self._inbox[:]
            self._inbox.clear()
        return msgs

    @property
    def alive(self) -> bool:
        return self._running and self._ws is not None and self._ws.connected

    def close(self):
        self._running = False
        if self._ws:
            try:
                self._ws.close()
            except Exception:
                pass
            self._ws = None
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2)
        self._thread = None


# ── provider ───────────────────────────────────────────────────
class CloudflareProvider:
    """One Cloudflare Playground WebSocket session.

    Lifecycle: create → (optional set_*) → chat() generator → close().
    `proxy` routes the whole session through a proxy; None = direct.
    """

    def __init__(
        self,
        model: str = "@cf/zai-org/glm-4.7-flash",
        system: str = "You are a helpful assistant.",
        temperature: float = 1.0,
        max_tokens: Optional[int] = None,
        timeout_init: int = 60,
        timeout_idle: int = 45,
        use_cache: bool = True,
        debug: bool = False,
        proxy: Optional[str] = None,
    ):
        self.model = _resolve_model(model)
        self.system = system
        self.temperature = temperature
        self.max_tokens = max_tokens
        self.timeout_init = timeout_init
        self.timeout_idle = timeout_idle
        self.use_cache = use_cache
        self.debug = debug
        self.proxy = normalize_proxy(proxy)

        self.history: list[dict] = []
        self.models: list[dict] = []
        self._chat_models: list[dict] = []
        self.last_response = ""
        self.last_reasoning = ""
        self.boot_seconds: Optional[float] = None

        self._sid = ""
        self._transport = None
        self._mode = ""
        self._on = False
        self._last_use = time.time()
        self._req_ids: set[str] = set()      # ids we sent (stale-frame guard)
        self._closed = False

        self._boot()
        # GC-safe cleanup (no atexit leak: dead providers are finalized,
        # live ones are closed by their owner).
        weakref.finalize(self, self._final_close, id(self))

    # ── debug ────────────────────────────────────────────
    def _d(self, *a):
        if self.debug:
            print("[provider]", *a, file=sys.stderr, flush=True)

    def _pull(self) -> list[str]:
        msgs = self._transport.recv()
        if self.debug:
            for m in msgs:
                self._d("←", str(m)[:160])
        return msgs

    def _push(self, obj):
        raw = json.dumps(obj, ensure_ascii=False)
        self._d("→", raw[:300])
        if not self._transport.send(raw):
            raise RuntimeError("WebSocket send failed")

    # ── boot ─────────────────────────────────────────────
    def _boot(self):
        t0 = time.time()
        self._sid = _make_sid()
        url = _make_ws_url(self._sid, uuid.uuid4())

        errors = []
        try:
            t = _CurlTransport(debug=self.debug, proxy=self.proxy)
            t.connect(url)
            self._transport = t
            self._mode = "curl"
        except Exception as e:
            errors.append(f"curl_cffi: {e}")

        if self._transport is None:
            if self.proxy:
                raise ConnectionError(
                    f"proxy connect failed via {self.proxy}: "
                    + "; ".join(errors)[:200])
            try:
                t = _WsClientTransport(debug=self.debug)
                t.connect(url)
                self._transport = t
                self._mode = "ws-client"
            except Exception as e:
                errors.append(f"websocket-client: {e}")
                raise ConnectionError(
                    "All WebSocket transports failed.\n  "
                    + "\n  ".join(errors))

        self._on = True

        # handshake: wait for the three initial protocol messages
        want = {"cf_agent_identity", "cf_agent_state",
                "cf_agent_mcp_servers"}
        seen = set()
        deadline = time.time() + 12
        while time.time() < deadline and not want <= seen:
            for raw in self._pull():
                try:
                    seen.add(json.loads(raw).get("type", ""))
                except Exception:
                    pass
            time.sleep(0.05)
        self._d(f"handshake: {sorted(seen)}")

        self._push({"type": "cf_agent_stream_resume_request"})
        time.sleep(0.3)
        self._pull()

        self._load_models()
        if self.max_tokens is None:
            self.max_tokens = self._ctx_window(self.model)
        self._sync()
        self.boot_seconds = round(time.time() - t0, 2)

    # ── models ───────────────────────────────────────────
    def _load_models(self):
        if self.use_cache:
            cached = _Cache.load()
            if cached:
                self.models = cached
                self._chat_models = self._text_gen(cached)
                return
        self._fetch_models()
        if self.models and self.use_cache:
            _Cache.save(self.models)

    @staticmethod
    def _text_gen(models):
        return [m for m in models
                if m.get("task", {}).get("name") == "Text Generation"]

    def _fetch_models(self):
        rid = str(uuid.uuid4())
        self._push({"args": [], "id": rid, "method": "getModels",
                    "type": "rpc"})
        deadline = time.time() + 15
        while time.time() < deadline:
            for raw in self._pull():
                try:
                    d = json.loads(raw)
                except Exception:
                    continue
                if (d.get("type") == "rpc" and d.get("id") == rid
                        and d.get("done") and d.get("success")):
                    self.models = d.get("result", []) or []
                    self._chat_models = self._text_gen(self.models)
                    return
            time.sleep(0.05)
        self._d("warning: model fetch timed out")

    def _ctx_window(self, model_name: str) -> int:
        for m in self._chat_models:
            if m.get("name") == model_name:
                for p in m.get("properties", []):
                    if p.get("property_id") == "context_window":
                        try:
                            return int(p["value"])
                        except (ValueError, KeyError):
                            pass
        return 4096

    def _resolve(self, name: str) -> str:
        if not name:
            return name
        if name.startswith(("@cf/", "@hf/")):
            return name
        for m in self._chat_models:
            full = m.get("name", "")
            if full.rsplit("/", 1)[-1] == name or full == name:
                return full
        return _SHORT_TO_FULL.get(name, name)

    def _sync(self):
        state = {"model": self.model,
                 "temperature": self.temperature,
                 "stream": True,
                 "system": self.system,
                 "useExternalProvider": False,
                 "externalProvider": "openai",
                 "authMethod": "provider-key"}
        if self.max_tokens:
            state["maxTokens"] = self.max_tokens
        self._push({"type": "cf_agent_state", "state": state})
        time.sleep(0.15)
        self._pull()

    # ── setters ──────────────────────────────────────────
    def set_model(self, name):
        self.model = self._resolve(name)
        self.max_tokens = self._ctx_window(self.model)
        if self._on:
            self._sync()
        return self

    def set_system(self, prompt):
        self.system = prompt
        if self._on:
            self._sync()
        return self

    def set_temperature(self, t: float):
        self.temperature = max(0.0, min(2.0, t))
        if self._on:
            self._sync()
        return self

    def clear_history(self):
        self.history.clear()

    def get_history(self) -> list[dict]:
        return _Conv.to_openai(self.history, self.system)

    def list_models(self) -> list[dict]:
        return [{"name": m.get("name", ""),
                 "short": m.get("name", "").rsplit("/", 1)[-1],
                 "context": self._ctx_window(m.get("name", "")),
                 "active": m.get("name") == self.model}
                for m in self._chat_models]

    # ── chat (blocking streaming generator) ──────────────
    def ensure_alive(self) -> bool:
        if self._closed:
            return False          # owner closed us — never resurrect
        if self._transport is not None and self._transport.alive:
            return True
        self._d("transport dead — reconnecting")
        try:
            self._close_transport()
            self._boot()
            return self._on
        except Exception as e:
            self._d(f"reconnect failed: {e}")
            return False

    def chat(
        self,
        data: str = None,
        messages: list[dict] = None,
        model: str = None,
        temperature: float = None,
        system: str = None,
        max_tokens: int = None,
    ) -> Generator[str, None, None]:
        """Yield text/reasoning chunks. `<think>` … `</think>` wraps
        reasoning. Raises on boot/transport failure before first chunk."""
        if not self._on:
            raise RuntimeError("Not connected")
        if not messages and not data:
            raise ValueError("Provide 'messages' or 'data'")

        if not self.ensure_alive():
            raise RuntimeError(
                "WebSocket unavailable — check network / proxy egress")

        self._last_use = time.time()
        changed = False

        if model:
            full = self._resolve(model)
            if full != self.model:
                self.model = full
                self.max_tokens = self._ctx_window(full)
                changed = True
        if temperature is not None and temperature != self.temperature:
            self.temperature = max(0.0, min(2.0, temperature))
            changed = True
        if system and system != self.system:
            self.system = system
            changed = True
        if max_tokens is not None:
            self.max_tokens = max(1, min(int(max_tokens), 8192))

        if messages:
            sys_p, cf_msgs = _Conv.to_cf(messages)
            if sys_p and sys_p != self.system:
                self.system = sys_p
                changed = True
            self.history = cf_msgs
        else:
            self.history.append({"role": "user",
                                 "parts": [{"type": "text", "text": data}],
                                 "id": _rid(16)})

        if changed:
            self._sync()

        req = _Build.req(self.history, self.max_tokens)
        self._req_ids.add(req["id"])                 # ← remember our request
        self._push(req)

        full_text = ""
        reasoning = ""
        error = None
        got_first = False
        done = False
        last_data = time.time()
        reasoning_open = False
        retried = False

        while not done:
            if not self._transport.alive:
                if self._closed:
                    break         # owner closed us mid-stream — stop now
                if not retried:
                    retried = True
                    self._d("transport lost mid-stream — one retry")
                    if self.ensure_alive():
                        if reasoning_open:
                            yield "\n</think>\n\n"
                            reasoning_open = False
                        if full_text:
                            yield "\n[connection interrupted — reconnected]\n\n"
                        full_text = reasoning = ""
                        got_first = False
                        error = None
                        done = False
                        last_data = time.time()
                        req = _Build.req(self.history, self.max_tokens)
                        self._req_ids.add(req["id"])
                        self._push(req)
                        continue
                if not full_text:
                    yield "[Connection lost]"
                break

            msgs = self._pull()
            if not msgs:
                elapsed = time.time() - last_data
                limit = self.timeout_idle if got_first else self.timeout_init
                if elapsed > limit:
                    if not full_text:
                        yield "[Timeout — no response]"
                    break
                time.sleep(0.015 if got_first else 0.04)
                continue

            last_data = time.time()

            for raw in msgs:
                try:
                    f = json.loads(raw)
                except Exception:
                    continue

                if f.get("type") != "cf_agent_use_chat_response":
                    # honour cancels for our own in-flight requests
                    if f.get("type") == "cf_agent_chat_request_cancel":
                        done = True
                        break
                    continue

                # ── stale-frame guard: ignore responses to
                #    requests this provider never sent
                fid = f.get("id")
                if fid and self._req_ids and fid not in self._req_ids:
                    self._d(f"ignoring stale frame for request {fid}")
                    continue

                body_str = f.get("body", "")
                if body_str:
                    try:
                        b = json.loads(body_str)
                    except Exception:
                        continue
                    bt = b.get("type", "")

                    if bt == "reasoning-start":
                        reasoning_open = True
                        got_first = True
                        yield "<think>\n"

                    elif bt == "reasoning-delta":
                        delta = b.get("delta", "")
                        if delta:
                            reasoning += delta
                            got_first = True
                            yield delta

                    elif bt == "reasoning-end":
                        if reasoning_open:
                            reasoning_open = False
                            yield "\n</think>\n\n"

                    elif bt == "text-delta":
                        delta = b.get("delta", "")
                        if reasoning_open:
                            reasoning_open = False
                            yield "\n</think>\n\n"
                        if delta:
                            full_text += delta
                            got_first = True
                            yield delta

                    elif bt == "error":
                        error = b.get("message", str(b))

                if f.get("done", False):
                    done = True
                    break

        if reasoning_open:
            yield "\n</think>\n\n"

        if error:
            self._d("server error:", error)
            if not full_text:
                yield f"[Error: {error}]"

        if full_text:
            self.history.append({"id": _asst_id(), "role": "assistant",
                                 "parts": [{"type": "step-start"},
                                           {"type": "text", "text": full_text,
                                            "state": "done"}]})

        self.last_response = full_text
        self.last_reasoning = reasoning

    def ask(self, prompt: str, **kw) -> str:
        return "".join(self.chat(data=prompt, **kw))

    def cancel(self):
        """Best-effort server-side cancel (keeps the socket usable)."""
        try:
            if self._transport and self._transport.alive:
                self._push({"type": "cf_agent_chat_request_cancel"})
                return True
        except Exception:
            pass
        return False

    # ── teardown ─────────────────────────────────────────
    def _close_transport(self):
        if self._transport:
            try:
                self._transport.close()
            except Exception:
                pass
            self._transport = None
        self._on = False

    @staticmethod
    def _final_close(_id):
        pass  # weakref.finalize hook — transport threads are daemons

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._close_transport()
        self._d("closed")

    @property
    def idle_for(self) -> float:
        return time.time() - self._last_use

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def __repr__(self):
        s = "✅" if self._on else "❌"
        via = f" via {self.proxy}" if self.proxy else " direct"
        return (f"CloudflareProvider({s} mode={self._mode!r} "
                f"model={self.model!r}{via})")
