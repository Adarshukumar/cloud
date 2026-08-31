"""
mock_miner.py — offline stand-in for the proxy-miner server
===========================================================
Serves the exact same JSON API as
https://github.com/Adarshukumar/RepopoxRev/tree/main/proxy-miner
(https://adarshu07-no-plz.hf.space) so the whole CFC stack can be
developed/tested with zero internet access.

Endpoints (subset, same shapes):
    GET /api/proxies?protocol=&country_code=&limit=&sort=&order=
    GET /api/proxies/raw
    GET /api/stats
    GET /api/health

The default dataset points at the local mock proxy (mock_proxy.py,
:8801) plus a couple of deliberately-dead entries so validation shows
both ✓ and ✗ paths.

Run:  python mock_miner.py          # :8800
"""
import json
import os
import time
import urllib.parse

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse

PORT = int(os.environ.get("MOCK_MINER_PORT", "8800"))
GOOD_PROXY_PORT = int(os.environ.get("MOCK_PROXY_PORT", "8801"))

app = FastAPI(title="mock proxy-miner")
_STARTED = time.time()


def _rows():
    return [
        {
            "ip": "127.0.0.1", "port": GOOD_PROXY_PORT,
            "proxy": f"127.0.0.1:{GOOD_PROXY_PORT}",
            "country": "India", "country_code": "IN", "flag": "🇮🇳",
            "city": "Ghaziabad", "ip_risk": {"level": None, "score": None},
            "protocols": ["HTTP", "HTTPS"], "anonymity": "Elite",
            "uptime": "99%", "delay": "12 ms",
            "checked": time.strftime("%H:%M:%S %d.%m.%Y"),
            "last_seen": "just now", "source": "mockminer",
            "upstream_source": None, "response": 120, "google": None,
            "first_seen": "2026-08-30T10:00:00+05:30",
            "last_updated": time.strftime("%Y-%m-%dT%H:%M:%S+05:30"),
        },
        {
            "ip": "127.0.0.1", "port": 9,               # discard — dead
            "proxy": "127.0.0.1:9",
            "country": "Nowhere", "country_code": "XX", "flag": None,
            "city": None, "ip_risk": {"level": None, "score": None},
            "protocols": ["HTTP"], "anonymity": "Unknown",
            "uptime": None, "delay": "9999 ms",
            "checked": None, "last_seen": "1 h",
            "source": "mockminer", "upstream_source": None,
            "response": None, "google": None,
            "first_seen": "2026-08-30T10:00:00+05:30",
            "last_updated": "2026-08-30T10:00:00+05:30",
        },
        {
            "ip": "127.0.0.1", "port": 8802,            # nothing there
            "proxy": "127.0.0.1:8802",
            "country": "Japan", "country_code": "JP", "flag": "🇯🇵",
            "city": "Tokyo", "ip_risk": {"level": None, "score": None},
            "protocols": ["SOCKS5"], "anonymity": "Anonymous",
            "uptime": None, "delay": "250 ms",
            "checked": None, "last_seen": "5 m",
            "source": "mockminer", "upstream_source": None,
            "response": None, "google": None,
            "first_seen": "2026-08-30T10:00:00+05:30",
            "last_updated": "2026-08-30T10:00:00+05:30",
        },
    ]


@app.get("/api/proxies")
def proxies(request: Request):
    q = {k: v for k, v in request.query_params.items()}
    rows = _rows()
    if q.get("protocol"):
        rows = [r for r in rows
                if q["protocol"].upper() in [p.upper() for p in r["protocols"]]]
    if q.get("country_code"):
        rows = [r for r in rows
                if r["country_code"] == q["country_code"].upper()]
    limit = min(int(q.get("limit", 100) or 100), 1000)
    rows = rows[:limit]
    return JSONResponse({"count": len(rows), "total_available": len(_rows()),
                         "page": 1, "per_page": limit,
                         "total_pages": 1, "proxies": rows})


@app.get("/api/proxies/raw")
def raw():
    return PlainTextResponse("\n".join(r["proxy"] for r in _rows()) + "\n")


@app.get("/api/stats")
def stats():
    return {"total": len(_rows()),
            "providers": {"mockminer": len(_rows())},
            "countries": 3,
            "protocols": ["HTTP", "HTTPS", "SOCKS5"],
            "uptime_seconds": int(time.time() - _STARTED),
            "last_run": {"at": time.time(), "added": 0, "updated": 0}}


@app.get("/api/health")
def health():
    return {"status": "ok", "version": "mock-1.0",
            "uptime_seconds": int(time.time() - _STARTED),
            "db": {"path": ":memory:", "count": len(_rows()),
                   "healthy": True},
            "scheduler": {"enabled": False},
            "active_run": None, "last_error": None}


if __name__ == "__main__":
    print(f"[mock-miner] proxy-miner stub on http://127.0.0.1:{PORT}"
          f" (good proxy → 127.0.0.1:{GOOD_PROXY_PORT})")
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="warning")
