"""models.py — CFC pydantic schemas"""
from typing import List, Optional
from pydantic import BaseModel, Field


class Message(BaseModel):
    role: str                      # user | assistant | system
    content: str


class ChatRequest(BaseModel):
    messages: List[Message]
    model: str = "@cf/zai-org/glm-4.7-flash"
    temperature: float = Field(default=0.7, ge=0.0, le=2.0)
    system: Optional[str] = None
    max_tokens: Optional[int] = Field(default=None, ge=1, le=8192)
    session_id: Optional[str] = None      # sticky proxy routing key
    proxy: Optional[str] = None           # "auto" | "direct" | <proxy url>


class MinerRefreshRequest(BaseModel):
    protocol: Optional[str] = None       # HTTP | HTTPS | SOCKS4 | SOCKS5
    country_code: Optional[str] = None
    anonymity: Optional[str] = None
    source: Optional[str] = None
    q: Optional[str] = None
    limit: int = Field(default=100, ge=1, le=1000)
    sort: str = "delay"
    order: str = "asc"


class ValidateRequest(BaseModel):
    level: str = "tls"                   # tcp | tls | ws | chat
    count: int = Field(default=12, ge=1, le=50)
    only: Optional[List[str]] = None     # specific proxy urls
    # concurrency fixed by the JobRunner (16)


class RouteRequest(BaseModel):
    session_id: str
    proxy: str                           # "auto" | "direct" | <proxy url>
