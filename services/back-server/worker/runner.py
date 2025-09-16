import asyncio
import logging
import time
from typing import Optional, Dict, Any

import redis.asyncio as redis
import orjson

from .settings import (
    REDIS_URL, MAX_RETRIES, VISIBILITY_TMO_S,
    BACKOFF_BASE_S, GPU_CONCURRENCY, LIGHT_CONCURRENCY,
    DEFAULT_CONCURRENCY, KNOWN_QUEUES
)
from .handlers import HANDLERS, init_semaphores

logger = logging.getLogger(__name__)


class QueueWorker:
    def __init__(self):
        self.redis_pool = None
        self.running = False

    async def startup(self):
        """워커 초기화"""
        self.redis_pool = redis.from_url(REDIS_URL)
        init_semaphores(GPU_CONCURRENCY, LIGHT_CONCURRENCY, DEFAULT_CONCURRENCY)
        self.running = True
        logger.info(f"워커 시작됨 - 처리할 큐: {KNOWN_QUEUES}")
        logger.info(f"동시성 설정 - GPU: {GPU_CONCURRENCY}, Light: {LIGHT_CONCURRENCY}, Default: {DEFAULT_CONCURRENCY}")

    async def shutdown(self):
        """워커 종료"""
        self.running = False
        if self.redis_pool:
            await self.redis_pool.close()
        logger.info("워커 종료됨")

    async def delayed_mover(self):
        """지연 큐(delayed)에서 준비된 작업들을 메인 큐로 이동"""
        while self.running:
            try:
                for queue_name in KNOWN_QUEUES:
                    queue_name = queue_name.strip()
                    delayed_key = f"q:{queue_name}:delayed"
                    main_queue_key = f"q:{queue_name}"

                    now = int(time.time())

                    # 현재 시간 이전의 작업들 조회 (ZRANGEBYSCORE)
                    ready_jobs = await self.redis_pool.zrangebyscore(
                        delayed_key, 0, now, start=0, num=10
                    )

                    for job_data in ready_jobs:
                        # 트랜잭션으로 지연 큐에서 제거하고 메인 큐에 추가
                        pipe = self.redis_pool.pipeline()
                        pipe.zrem(delayed_key, job_data)
                        pipe.lpush(main_queue_key, job_data)
                        await pipe.execute()

                    if ready_jobs:
                        logger.info(f"{queue_name} 큐로 {len(ready_jobs)}개 작업 이동")

            except Exception as e:
                logger.error(f"지연 큐 이동 중 오류: {e}")

            await asyncio.sleep(5)  # 5초마다 체크

    async def reaper(self):
        """처리 중인 작업 중 타임아웃된 것들 복구 (워커 크래시 대비)"""
        while self.running:
            try:
                for queue_name in KNOWN_QUEUES:
                    queue_name = queue_name.strip()
                    processing_key = f"q:{queue_name}:processing"
                    main_queue_key = f"q:{queue_name}"

                    now = int(time.time())

                    # 타임아웃된 작업들 찾기 (ZRANGEBYSCORE deadline < now)
                    timed_out = await self.redis_pool.zrangebyscore(
                        processing_key, 0, now - 1, start=0, num=10, withscores=True
                    )

                    for job_id_bytes, deadline in timed_out:
                        job_id = job_id_bytes.decode()
                        backup_key = f"proc:{job_id}"

                        # 백업된 작업 데이터 복구
                        job_data = await self.redis_pool.get(backup_key)
                        if job_data:
                            # 메인 큐에 다시 추가
                            await self.redis_pool.lpush(main_queue_key, job_data)
                            logger.warning(f"타임아웃 복구: {job_id} ({queue_name})")

                        # processing과 backup에서 제거
                        await self.redis_pool.zrem(processing_key, job_id)
                        await self.redis_pool.delete(backup_key)

            except Exception as e:
                logger.error(f"타임아웃 복구 중 오류: {e}")

            await asyncio.sleep(30)  # 30초마다 체크

    async def worker_loop(self):
        """메인 워커 루프 - 큐에서 작업을 가져와서 처리"""
        while self.running:
            try:
                # 라운드로빈 방식으로 큐 순회
                queue_keys = [f"q:{q.strip()}" for q in KNOWN_QUEUES]

                # BRPOP으로 5초 타임아웃으로 대기
                result = await self.redis_pool.brpop(queue_keys, timeout=5)

                if not result:
                    continue  # 타임아웃 - 다시 시도

                queue_key, job_data = result
                queue_name = queue_key.decode().split(':')[1]  # "q:gpu_heavy" -> "gpu_heavy"

                try:
                    job = orjson.loads(job_data)
                    job_id = job.get("id")

                    if not job_id:
                        logger.error(f"작업 ID가 없음: {job}")
                        continue

                    logger.info(f"작업 처리 시작: {job_id} ({queue_name})")

                    # processing에 등록 (visibility timeout 설정)
                    deadline = int(time.time()) + VISIBILITY_TMO_S
                    processing_key = f"q:{queue_name}:processing"
                    backup_key = f"proc:{job_id}"

                    await self.redis_pool.zadd(processing_key, {job_id: deadline})
                    await self.redis_pool.set(backup_key, job_data, ex=VISIBILITY_TMO_S + 60)

                    # 핸들러 실행
                    handler = HANDLERS.get(queue_name, HANDLERS["default"])
                    await handler(job)

                    # 처리 완료 - processing과 backup에서 제거
                    await self.redis_pool.zrem(processing_key, job_id)
                    await self.redis_pool.delete(backup_key)

                    logger.info(f"작업 처리 완료: {job_id}")

                except Exception as e:
                    # 처리 실패 - 재시도 또는 DLQ로 이동
                    await self._handle_job_failure(job, queue_name, str(e))

            except Exception as e:
                logger.error(f"워커 루프 오류: {e}")
                await asyncio.sleep(1)

    async def _handle_job_failure(self, job: Dict[str, Any], queue_name: str, error: str):
        """작업 실패 처리 - 재시도 또는 DLQ로 이동"""
        job_id = job.get("id", "unknown")
        attempts = job.get("attempts", 0) + 1

        logger.error(f"작업 실패: {job_id} (시도: {attempts}/{MAX_RETRIES}), 오류: {error}")

        # processing과 backup에서 제거
        processing_key = f"q:{queue_name}:processing"
        backup_key = f"proc:{job_id}"
        await self.redis_pool.zrem(processing_key, job_id)
        await self.redis_pool.delete(backup_key)

        job["attempts"] = attempts

        if attempts >= MAX_RETRIES:
            # 최대 재시도 초과 - DLQ로 이동
            dlq_key = f"q:{queue_name}:dlq"
            await self.redis_pool.lpush(dlq_key, orjson.dumps(job))
            logger.warning(f"DLQ로 이동: {job_id}")
        else:
            # 지수 백오프로 재시도
            delay = BACKOFF_BASE_S * (2 ** (attempts - 1))
            ready_at = int(time.time()) + delay
            job["ready_at"] = ready_at

            delayed_key = f"q:{queue_name}:delayed"
            await self.redis_pool.zadd(delayed_key, {orjson.dumps(job): ready_at})
            logger.info(f"재시도 예약: {job_id} (지연: {delay}초)")

    async def run(self):
        """전체 워커 실행"""
        await self.startup()

        try:
            # 백그라운드 태스크들 + 여러 워커 루프 실행
            tasks = [
                asyncio.create_task(self.delayed_mover()),
                asyncio.create_task(self.reaper()),
                # 여러 워커 루프로 진정한 동시성 달성
                asyncio.create_task(self.worker_loop()),
                asyncio.create_task(self.worker_loop()),
                asyncio.create_task(self.worker_loop()),
                asyncio.create_task(self.worker_loop()),
                asyncio.create_task(self.worker_loop()),
            ]

            await asyncio.gather(*tasks)

        except KeyboardInterrupt:
            logger.info("종료 신호 받음")
        finally:
            await self.shutdown()


async def main():
    # 로깅 설정
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )

    worker = QueueWorker()
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())