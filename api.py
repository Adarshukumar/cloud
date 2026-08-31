"""
api.py — CFC programmatic API client
=====================================
Use the running CFC server from your own code, like an OpenAI-style SDK:

    from api import CFCClient
    cfc = CFCClient("http://127.0.0.1:8000")
    for chunk in cfc.stream("hello", model="@cf/moonshotai/kimi-k2.5"):
        print(chunk, end="")
"""
import json
import time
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
        d = self._get("/api/models")
        return d.get("data", [])

    def requests(self) -> dict:
        return self._get("/api/requests")

    # ── chat ─────────────────────────────────────────
    def chat(self, messages: list[dict], model: str = None,
             temperature: float = 0.7, system: str = None,
             max_tokens: int = None) -> str:
        """Non-streaming: returns the full answer text."""
        return "".join(self.stream(messages, model=model,
                                   temperature=temperature,
                                   system=system,
                                   max_tokens=max_tokens))

    def stream(self, messages, model: str = None,
               temperature: float = 0.7, system: str = None,
               max_tokens: int = None,
               client_id: str = None) -> Iterator[str]:
        """Streaming: yields answer text chunks as they arrive."""
        if isinstance(messages, str):
            messages = [{"role": "user", "content": messages}]
        payload = {
            "messages": messages,
            "model": model or "@cf/zai-org/glm-4.7-flash",
            "temperature": temperature,
            "stream": True,
        }
        if system:
            payload["system"] = system
        if max_tokens:
            payload["max_tokens"] = max_tokens
        if client_id:
            payload["client_id"] = client_id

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

    # ── helpers ──────────────────────────────────────
    def _get(self, path: str) -> dict:
        try:
            with urllib.request.urlopen(f"{self.base}{path}",
                                        timeout=15) as r:
                return json.loads(r.read())
        except Exception as e:
            raise CFCError(f"GET {path}: {e}")


if __name__ == "__main__":
    c = CFCClient()
    print("health:", c.health()["status"])
    print("models:", len(c.models()))
    print("--- streaming test ---")
    t0 = time.time()
    for chunk in c.stream("Say hello in 3 words",
                          model="@cf/zai-org/glm-4.7-flash"):
        print(chunk, end="", flush=True)
    print(f"\n--- done in {time.time()-t0:.1f}s ---")
