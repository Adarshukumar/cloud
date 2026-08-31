"""
mock.py — offline Cloudflare protocol mock (for testing without network)

Special test hook: if the user message contains "[delay:5]" the mock
sleeps 5 seconds before the first response frame — lets you exercise the
v3 race-pipeline escalation (2 → 4 fan-out) deterministically.
"""
import asyncio
import json
import os
import re
import time
import uuid

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

HOST = "127.0.0.1"
PORT = int(os.environ.get("MOCK_PORT", "8799"))

app = FastAPI(title="CFC Mock Playground")

_MODELS = [
    {"name": "@cf/zai-org/glm-4.7-flash",
     "task": {"name": "Text Generation"},
     "properties": [{"property_id": "context_window", "value": "131072"}]},
    {"name": "@cf/moonshotai/kimi-k2.5",
     "task": {"name": "Text Generation"},
     "properties": [{"property_id": "context_window", "value": "262144"}]},
    {"name": "@cf/meta/llama-3.3-70b-instruct-fp8-fast",
     "task": {"name": "Text Generation"},
     "properties": [{"property_id": "context_window", "value": "24000"}]},
    {"name": "@cf/meta/llama-4-scout-17b-16e-instruct",
     "task": {"name": "Text Generation"},
     "properties": [{"property_id": "context_window", "value": "131072"}]},
    {"name": "@cf/qwen/qwq-32b",
     "task": {"name": "Text Generation"},
     "properties": [{"property_id": "context_window", "value": "32768"}]},
    {"name": "@cf/deepseek-ai/deepseek-r1-distill-qwen-32b",
     "task": {"name": "Text Generation"},
     "properties": [{"property_id": "context_window", "value": "32768"}]},
]

_REPLIES = [
    ("The user asked something simple, so a short reply is right.",
     "Hello! I am the CFC mock agent. The v3 race pipeline works: my "
     "request raced on 2 WebSockets and I won the race to answer first. "
     "All parallel, all fast."),
    ("This is a coding question. Give a clean minimal example.",
     "Here is the pipeline in one line:\n\n```python\n"
     "race(request) -> 2 workers -> first token wins -> stream winner\n```\n\n"
     "If nobody starts in 10s, we fan out to 4 workers. Losers are "
     "cancelled and returned to the pool."),
    ("Summarize the architecture clearly.",
     "CFC v3 = pre-booted WebSocket pool + hedged race pipeline. Every "
     "user request fans out to 2 providers at once; the first to respond "
     "wins and streams to the client. No user blocks another; all run in "
     "parallel async."),
]


@app.websocket("/agents/playground/{session_id}")
async def playground(ws: WebSocket, session_id: str):
    await ws.accept()
    print(f"[mock] session {session_id[:36]}... connected", flush=True)

    await ws.send_text(json.dumps({
        "type": "cf_agent_identity", "id": str(uuid.uuid4()),
        "identity": {"name": "playground", "version": "mock"}}))
    await ws.send_text(json.dumps({
        "type": "cf_agent_state", "id": str(uuid.uuid4()),
        "state": {"connected": True}}))
    await ws.send_text(json.dumps({
        "type": "cf_agent_mcp_servers", "id": str(uuid.uuid4()),
        "servers": []}))

    try:
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            mtype = msg.get("type", "")

            if mtype == "cf_agent_stream_resume_request":
                await ws.send_text(json.dumps({
                    "type": "cf_agent_stream_resume_none",
                    "id": str(uuid.uuid4())}))

            elif mtype == "rpc":
                await ws.send_text(json.dumps({
                    "type": "rpc", "id": msg.get("id"), "done": True,
                    "success": True, "result": _MODELS}))

            elif mtype == "cf_agent_state":
                await ws.send_text(json.dumps({
                    "type": "cf_agent_state", "id": str(uuid.uuid4()),
                    "state": msg.get("state", {})}))

            elif mtype == "cf_agent_use_chat_request":
                await _handle_chat(ws, msg)

            elif mtype == "cf_agent_chat_clear":
                await ws.send_text(json.dumps({
                    "type": "cf_agent_chat_clear",
                    "id": str(uuid.uuid4())}))
            else:
                print(f"[mock] unhandled: {mtype}", flush=True)

    except WebSocketDisconnect:
        print(f"[mock] {session_id[:36]}... disconnected", flush=True)
    except Exception as e:
        print(f"[mock] error: {e}", flush=True)
    finally:
        try:
            await ws.close()
        except Exception:
            pass


async def _handle_chat(ws: WebSocket, msg: dict):
    req_id = msg.get("id") or str(uuid.uuid4())
    user_text = ""
    try:
        body = json.loads(msg.get("init", {}).get("body", "{}"))
        for m in body.get("messages", []):
            if m.get("role") == "user":
                for p in m.get("parts", []):
                    if p.get("type") == "text":
                        user_text = p.get("text", "")
    except Exception:
        pass

    # test hook: [delay:N] sleeps N seconds before first frame
    delay = 0.0
    m = re.search(r"\[delay:([\d.]+)\]", user_text)
    if m:
        delay = float(m.group(1))

    idx = int(time.time()) % len(_REPLIES)
    reason, text = _REPLIES[idx]

    def frame(inner: dict, done: bool = False):
        return json.dumps({
            "type": "cf_agent_use_chat_response", "id": req_id,
            "body": json.dumps(inner, ensure_ascii=False),
            "done": done}, ensure_ascii=False)

    if delay > 0:
        print(f"[mock] delaying first frame {delay}s", flush=True)
        await asyncio.sleep(delay)

    await ws.send_text(frame({"type": "start",
                              "messageId": f"assistant_{int(time.time()*1000)}"}))
    await ws.send_text(frame({"type": "reasoning-start"}))
    for tok in _chunks(reason, 4):
        await ws.send_text(frame({"type": "reasoning-delta", "delta": tok}))
        await asyncio.sleep(0.01)
    await ws.send_text(frame({"type": "reasoning-end"}))
    for tok in _chunks(text, 5):
        await ws.send_text(frame({"type": "text-delta", "delta": tok}))
        await asyncio.sleep(0.01)
    await ws.send_text(frame({"type": "text-end"}, done=True))


def _chunks(s: str, n: int):
    for i in range(0, len(s), n):
        yield s[i:i + n]


if __name__ == "__main__":
    print(f"[mock] CFC mock playground on ws://{HOST}:{PORT}/agents/playground/...")
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="warning")
