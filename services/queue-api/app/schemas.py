from pydantic import BaseModel, Field
from typing import Dict, Any, Optional
from datetime import datetime


class EnqueueRequest(BaseModel):
    queue: Optional[str] = None
    payload: Dict[str, Any]
    idempotency_key: Optional[str] = None
    delay_s: int = Field(default=0, ge=0)


class EnqueueResponse(BaseModel):
    enqueued: bool
    queue: str
    job_id: str


class HealthResponse(BaseModel):
    status: str


class QueueInfo(BaseModel):
    name: str
    description: str


class QueuesResponse(BaseModel):
    queues: list[QueueInfo]


class DLQRequest(BaseModel):
    queue: str
    limit: int = Field(default=10, ge=1, le=100)


class RetryResponse(BaseModel):
    retried: int


class Job(BaseModel):
    id: str
    queue: str
    payload: Dict[str, Any]
    attempts: int = 0
    ready_at: int = Field(default_factory=lambda: int(datetime.now().timestamp()))