"""
api.py — CFC v4 programmatic client
===================================
Talk to a running CFC server from your own code:

    from api import CFCClient
    cfc = CFCClient("http://127.0.0.1:8000")

    cfc.proxies_refresh()                    # pull from the miner
    cfc.proxies_validate(level="chat")       # parallel validation job
    for chunk in cfc.stream("hello", session_id="me-1"):
        print(chunk, end="")                 # sticky proxy per session
"""
import json
import time
import urllib.error
import urllib.request
from typing import Iterator, Optional


class CFCError(Exception):
    pass


class CFCClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8000",
                 timeout: float = 300):
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    # ── info ─────────────────────────────────────────
    def health(self) -> dict:
        return self._get("/api/health")

    def models(self) -> list[dict]:
        return self._get("/api/models").get("data", [])

    def proxies(self, session_id: str = None) -> dict:
        q = f"?session_id={session_id}" if session_id else ""
        return self._get("/api/proxies" + q)

    # ── proxy management ─────────────────────────────
    def proxies_refresh(self, protocol=None, country_code=None,
                        limit=100) -> dict:
        return self._post("/api/proxies/refresh",
                          {"protocol": protocol,
                           "country_code": country_code,
                           "limit": limit})

    def proxies_validate(self, level="tls", count=12,
                         only: list = None, wait=True) -> dict:
        """Start a validation job; wait for it if `wait`."""
        j = self._post("/api/proxies/validate",
                       {"level": level, "count": count, "only": only})
        if not wait:
            return j
        while True:
            job = self._get(f"/api/proxies/validate/{j['job_id']}")
            if job["state"] != "running":
                return job
            time.sleep(1.0)

    def route(self, session_id: str, proxy: str = "auto") -> dict:
        """Pin a session's egress: 'auto' | 'direct' | proxy url."""
        return self._post("/api/session/route",
                          {"session_id": session_id, "proxy": proxy})

    # ── chat ─────────────────────────────────────────
    def chat(self, messages, model=None, temperature=0.7, system=None,
             max_tokens=None, session_id=None, proxy=None) -> str:
        return "".join(self.stream(messages, model, temperature, system,
                                   max_tokens, session_id, proxy))

    def stream(self, messages, model: str = None, temperature: float = 0.7,
               system: str = None, max_tokens: int = None,
               session_id: str = None,
               proxy: Optional[str] = None) -> Iterator[str]:
        if isinstance(messages, str):
            messages = [{"role": "user", "content": messages}]
        payload = {"messages": messages,
                   "model": model or "@cf/zai-org/glm-4.7-flash",
                   "temperature": temperature, "stream": True}
        if system:
            payload["system"] = system
        if max_tokens:
            payload["max_tokens"] = max_tokens
        if session_id:
            payload["session_id"] = session_id
        if proxy:
            payload["proxy"] = proxy

        body = json.dumps(payload).encode()
        req = urllib.request.Request(
            f"{self.base}/api/chat", data=body,
            headers={"Content-Type": "application/json"})
        try:
            resp = urllib.request.urlopen(req, timeout=self.timeout)
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:200]
            raise CFCError(f"HTTP {e.code}: {detail}")
        except Exception as e:
            raise CFCError(f"request failed: {e}")

        with resp:
            for raw in resp:
                line = raw.decode("utf-8", "replace").strip()
                if not line.startswith("data: "):
                    continue
                d = line[6:]
                if d == "[DONE]":
                    break
                try:
                    ev = json.loads(d)
                except Exception:
                    continue
                if ev.get("kind") == "error":
                    raise CFCError(ev.get("message", "unknown error"))
                if ev.get("kind") == "delta":
                    yield ev.get("text", "")

    # ── internals ────────────────────────────────────
    def _get(self, path: str) -> dict:
        try:
            with urllib.request.urlopen(f"{self.base}{path}",
                                        timeout=15) as r:
                return json.loads(r.read())
        except Exception as e:
            raise CFCError(f"GET {path}: {e}")

    def _post(self, path: str, body: dict) -> dict:
        req = urllib.request.Request(
            f"{self.base}{path}", data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:200]
            raise CFCError(f"POST {path}: HTTP {e.code}: {detail}")
        except Exception as e:
            raise CFCError(f"POST {path}: {e}")


if __name__ == "__main__":
    c = CFCClient()
    h = c.health()
    print("status:", h["status"], "| mode:", h["mode"],
          "| egress:", h["proxy"]["effective_mode"])
    print("models:", len(c.models()))
    r = c.proxies_refresh()
    print("miner pull:", r)
    job = c.proxies_validate(level="chat", count=3)
    print(f"validation: ✓{job['ok']} ✗{job['failed']}")
    print("--- chat ---")
    t0 = time.time()
    for chunk in c.stream("Say hello in 5 words", session_id="sdk-test"):
        print(chunk, end="", flush=True)
    print(f"\n--- {time.time()-t0:.1f}s ---")
