import uuid
import time
from typing import Optional, List

from fastapi import FastAPI, HTTPException, Query
import redis.asyncio as redis
import orjson
from datetime import datetime

from .schemas import (
    EnqueueRequest, EnqueueResponse, HealthResponse,
    QueuesResponse, QueueInfo, DLQRequest, RetryResponse, Job
)
from config.settings import (
    REDIS_URL, DEFAULT_QUEUE, IDEMPOTENCY_TTL_S, KNOWN_QUEUES
)

app = FastAPI(title="Simple Queue API")

# Redis 연결 풀 초기화
redis_pool = None

@app.on_event("startup")
async def startup_event():
    global redis_pool
    redis_pool = redis.from_url(REDIS_URL)

@app.on_event("shutdown")
async def shutdown_event():
    if redis_pool:
        await redis_pool.close()


@app.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(status="ok")


@app.get("/queues", response_model=QueuesResponse)
async def get_queues():
    """등록된 큐 목록과 설명 반환"""
    queue_descriptions = {
        "gpu_heavy": "GPU 집약적 작업 (동시성 제한)",
        "light": "경량 작업",
        "default": "기본 큐"
    }

    queues = []
    for queue_name in KNOWN_QUEUES:
        queues.append(QueueInfo(
            name=queue_name.strip(),
            description=queue_descriptions.get(queue_name.strip(), "일반 작업")
        ))

    return QueuesResponse(queues=queues)


@app.post("/enqueue", response_model=EnqueueResponse)
async def enqueue_job(request: EnqueueRequest):
    """작업을 큐에 추가"""
    queue_name = request.queue or DEFAULT_QUEUE
    job_id = str(uuid.uuid4())

    # idempotency key 체크
    if request.idempotency_key:
        lock_key = f"lock:{request.idempotency_key}"
        # SETNX로 중복 방지 (EX=TTL)
        is_new = await redis_pool.set(lock_key, job_id, nx=True, ex=IDEMPOTENCY_TTL_S)
        if not is_new:
            # 이미 존재하는 키 - 중복 요청
            existing_job_id = await redis_pool.get(lock_key)
            return EnqueueResponse(
                enqueued=False,
                queue=queue_name,
                job_id=existing_job_id.decode() if existing_job_id else job_id
            )

    # Job 객체 생성
    ready_at = int(time.time()) + request.delay_s
    job = Job(
        id=job_id,
        queue=queue_name,
        payload=request.payload,
        ready_at=ready_at
    )

    job_json = orjson.dumps(job.model_dump())

    if request.delay_s > 0:
        # 지연 큐에 추가 (ZADD score=ready_at)
        await redis_pool.zadd(f"q:{queue_name}:delayed", {job_json: ready_at})
    else:
        # 즉시 처리 큐에 추가 (LPUSH)
        await redis_pool.lpush(f"q:{queue_name}", job_json)

    return EnqueueResponse(enqueued=True, queue=queue_name, job_id=job_id)


@app.get("/dlq")
async def get_dlq(
    queue: str = Query(..., description="큐 이름"),
    limit: int = Query(default=10, ge=1, le=100, description="조회할 아이템 수")
):
    """DLQ(Dead Letter Queue)에서 실패한 작업들 조회"""
    dlq_key = f"q:{queue}:dlq"

    # LRANGE로 최근 항목들 조회 (0부터 limit-1까지)
    items = await redis_pool.lrange(dlq_key, 0, limit - 1)

    jobs = []
    for item in items:
        try:
            job_data = orjson.loads(item)
            jobs.append(job_data)
        except Exception:
            # JSON 파싱 실패 시 건너뛰기
            continue

    return {"queue": queue, "failed_jobs": jobs, "count": len(jobs)}


@app.post("/dlq/retry", response_model=RetryResponse)
async def retry_dlq_jobs(request: DLQRequest):
    """DLQ에서 실패한 작업들을 다시 메인 큐로 이동"""
    dlq_key = f"q:{request.queue}:dlq"
    main_queue_key = f"q:{request.queue}"

    retried = 0

    for _ in range(request.limit):
        # RPOP로 DLQ에서 하나씩 꺼내기
        item = await redis_pool.rpop(dlq_key)
        if not item:
            break

        try:
            # attempts 초기화하여 다시 처리할 수 있도록 함
            job_data = orjson.loads(item)
            job_data["attempts"] = 0
            job_json = orjson.dumps(job_data)

            # 메인 큐에 다시 추가
            await redis_pool.lpush(main_queue_key, job_json)
            retried += 1
        except Exception:
            # 파싱 실패한 아이템은 다시 DLQ에 넣기
            await redis_pool.lpush(dlq_key, item)

    return RetryResponse(retried=retried)