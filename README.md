# Simple Queue System

Redis 기본 명령만으로 동작하는 간단한 멀티모듈 큐 시스템입니다. ARQ/Celery 없이 LPUSH/BRPOP, ZSET(지연큐), 간단한 processing 추적으로 구현되었습니다.

## 구성 요약

```
┌─────────────────┐    ┌──────────────┐    ┌─────────────────┐
│   queue-api     │    │    Redis     │    │   back-server   │
│  (FastAPI)      │────│   (Queue)    │────│   (Worker)      │
│  - /enqueue     │    │              │    │  - gpu_heavy    │
│  - /dlq         │    │              │    │  - light        │
│  - /dlq/retry   │    │              │    │  - default      │
└─────────────────┘    └──────────────┘    └─────────────────┘
```

**큐 시스템 동작 원리:**
- **생산**: LPUSH로 메시지를 큐에 추가
- **소비**: BRPOP으로 큐에서 메시지를 가져와 처리
- **지연 처리**: ZSET을 이용한 delayed queue (score=ready_at)
- **실패 처리**: 지수 백오프로 재시도 후 DLQ로 이동
- **가시성 제어**: processing 큐로 워커 크래시 대비

## 프로젝트 구조

```
fastapi_simple_q_server_sample/
├── services/
│   ├── queue-api/          # FastAPI 기반 큐 서버 (생산자 API)
│   │   ├── app/
│   │   │   ├── main.py     # FastAPI 앱 및 엔드포인트
│   │   │   └── schemas.py  # Pydantic 스키마
│   │   ├── config/
│   │   │   └── settings.py # 설정
│   │   └── pyproject.toml
│   └── back-server/        # 큐 워커 (소비자)
│       ├── worker/
│       │   ├── runner.py   # 메인 워커 로직
│       │   ├── handlers.py # 큐별 작업 핸들러
│       │   └── settings.py # 워커 설정
│       └── pyproject.toml
├── docker/
│   ├── Dockerfile.api      # queue-api 도커파일
│   └── Dockerfile.worker   # back-server 도커파일
├── docker-compose.yml
├── .env.example
└── README.md
```

## 로컬 실행

### 1. Redis 실행
```bash
# Docker로 Redis 실행
docker run -d -p 6379:6379 redis:7-alpine

# 또는 로컬 설치된 Redis 사용
redis-server
```

### 2. queue-api 실행 (별도 터미널)
```bash
cd services/queue-api
pip install -e .
uvicorn app.main:app --reload
```

### 3. back-server 실행 (별도 터미널)
```bash
cd services/back-server
pip install -e .
python -m worker.runner
```

## Docker 실행

```bash
# 빌드 및 실행
docker compose up -d --build

# 로그 확인
docker compose logs -f

# 정리
docker compose down -v
```

## API 사용 예시

### 헬스체크
```bash
curl http://localhost:8000/health
```

### 큐 목록 조회
```bash
curl http://localhost:8000/queues
```

### 작업 추가

**GPU 집약적 작업:**
```bash
curl -X POST http://localhost:8000/enqueue \
  -H "Content-Type: application/json" \
  -d '{"queue":"gpu_heavy","payload":{"task":"train_model","epochs":10}}'
```

**경량 작업:**
```bash
curl -X POST http://localhost:8000/enqueue \
  -H "Content-Type: application/json" \
  -d '{"queue":"light","payload":{"task":"send_email","to":"user@example.com"}}'
```

**지연 작업 (60초 후 실행):**
```bash
curl -X POST http://localhost:8000/enqueue \
  -H "Content-Type: application/json" \
  -d '{"queue":"default","payload":{"task":"cleanup"},"delay_s":60}'
```

**멱등성 키 사용:**
```bash
curl -X POST http://localhost:8000/enqueue \
  -H "Content-Type: application/json" \
  -d '{"queue":"default","payload":{"task":"charge_payment"},"idempotency_key":"payment_123"}'
```

### 실패 테스트
```bash
# 의도적으로 실패시키는 작업
curl -X POST http://localhost:8000/enqueue \
  -H "Content-Type: application/json" \
  -d '{"queue":"gpu_heavy","payload":{"fail":true}}'
```

### DLQ(Dead Letter Queue) 조회
```bash
curl "http://localhost:8000/dlq?queue=gpu_heavy&limit=5"
```

### DLQ에서 재시도
```bash
curl -X POST http://localhost:8000/dlq/retry \
  -H "Content-Type: application/json" \
  -d '{"queue":"gpu_heavy","limit":3}'
```

## 환경 변수

`.env` 파일에서 설정 가능한 주요 변수들:

```bash
# Redis 연결
REDIS_URL=redis://redis:6379/0

# 큐 설정
DEFAULT_QUEUE=default
KNOWN_QUEUES=gpu_heavy,light,default

# 재시도 및 타임아웃
MAX_RETRIES=3                # 최대 재시도 횟수
VISIBILITY_TMO_S=120         # 가시성 타임아웃 (초)
BACKOFF_BASE_S=5             # 백오프 기본 시간 (초)
IDEMPOTENCY_TTL_S=600        # 멱등성 키 TTL (초)

# GPU 동시성
GPU_CONCURRENCY=2            # GPU 작업 동시 실행 제한
```

## 큐 타입별 특징

- **gpu_heavy**: GPU 집약적 작업, 동시성 제한 적용 (기본 2개)
- **light**: 가벼운 작업, 빠른 처리
- **default**: 일반적인 작업

## 주요 기능

### 1. 지연 큐 (Delayed Queue)
- `delay_s` 파라미터로 미래 시점에 실행할 작업 예약
- Redis ZSET을 이용하여 score=ready_at으로 관리

### 2. 멱등성 (Idempotency)
- `idempotency_key`로 중복 실행 방지
- Redis SETNX + TTL로 구현

### 3. 재시도 및 DLQ
- 실패한 작업은 지수 백오프로 재시도
- 최대 재시도 초과시 DLQ로 이동
- DLQ에서 수동으로 재시도 가능

### 4. 가시성 제어 (Visibility Timeout)
- 처리 중인 작업을 processing 큐에서 추적
- 워커 크래시시 타임아웃된 작업 자동 복구

### 5. 동시성 제어
- GPU 작업은 세마포어로 동시 실행 수 제한
- 시스템 리소스 보호

## 한계 및 주의사항

이 시스템은 **간단한 데모용**으로 설계되었습니다:

- **정확히-한번 보장 없음**: 애플리케이션 레벨에서 멱등성 보장 필요
- **제한된 관측성**: 운영 환경에서는 메트릭, 모니터링 시스템 추가 필요
- **락 정리 부족**: 장기 실행시 Redis 키 정리 메커니즘 필요
- **단순한 라우팅**: 큐 우선순위나 가중치 기능 없음

## 품질 검증

시스템이 올바르게 동작하는지 확인하려면:

1. `docker compose up -d --build` 실행
2. 위의 API 예시로 작업 추가
3. `docker compose logs -f back-server`로 처리 로그 확인
4. 실패 테스트로 DLQ 동작 확인
5. DLQ 재시도 기능 테스트

정상 동작시 back-server 로그에서 "작업 처리 완료" 메시지를 확인할 수 있습니다.