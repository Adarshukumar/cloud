"""models.py — pydantic schemas for CFC"""
from typing import Optional, List
from pydantic import BaseModel, Field


class Message(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    messages: List[Message]
    model: str = "@cf/zai-org/glm-4.7-flash"
    temperature: float = Field(default=0.7, ge=0.0, le=2.0)
    system: Optional[str] = None
    max_tokens: Optional[int] = None
    stream: bool = True
    client_id: Optional[str] = None   # which UI panel / user sent this


class ClearRequest(BaseModel):
    client_id: Optional[str] = None
