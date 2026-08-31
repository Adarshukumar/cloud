"""
server.py — CFC server runner
=============================
`python server.py` starts the CFC app (FastAPI/uvicorn — NOT flask).

The main index file (ui/index.html) is served by this server and
connects to it: any task performed in the UI talks to these endpoints.
"""
import os
import sys

import uvicorn

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

HOST = os.getenv("CFC_HOST", "0.0.0.0")
PORT = int(os.getenv("CFC_PORT", "8000"))

if __name__ == "__main__":
    print(f"CFC server starting on http://{HOST}:{PORT}  (uvicorn, not flask)")
    uvicorn.run("main:app", host=HOST, port=PORT, log_level="info")
