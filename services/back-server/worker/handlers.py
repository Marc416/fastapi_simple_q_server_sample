import asyncio
import logging
from typing import Dict, Any

# 큐별 동시성 제한을 위한 세마포어들
gpu_semaphore = None
light_semaphore = None
default_semaphore = None

logger = logging.getLogger(__name__)


def init_semaphores(gpu_concurrency: int, light_concurrency: int, default_concurrency: int):
    """모든 큐의 세마포어 초기화"""
    global gpu_semaphore, light_semaphore, default_semaphore
    gpu_semaphore = asyncio.Semaphore(gpu_concurrency)
    light_semaphore = asyncio.Semaphore(light_concurrency)
    default_semaphore = asyncio.Semaphore(default_concurrency)

    logger.info(f"세마포어 초기화: GPU={gpu_concurrency}, Light={light_concurrency}, Default={default_concurrency}")


async def gpu_job(job: Dict[str, Any]) -> None:
    """GPU 집약적 작업 처리 (동시성 제한 적용)"""
    async with gpu_semaphore:
        payload = job.get("payload", {})
        job_id = job.get("id", "unknown")

        logger.info(f"GPU 작업 시작: {job_id}, payload: {payload}")

        # 실패 유도 테스트
        if payload.get("fail"):
            logger.warning(f"GPU 작업 실패 유도: {job_id}")
            raise Exception(f"의도적 실패: {job_id}")

        # 실제로는 GPU 작업을 수행 (여기서는 데모용 sleep)
        await asyncio.sleep(2.0)

        logger.info(f"GPU 작업 완료: {job_id}")


async def light_job(job: Dict[str, Any]) -> None:
    """가벼운 작업 처리 (동시성 제한 적용)"""
    async with light_semaphore:
        payload = job.get("payload", {})
        job_id = job.get("id", "unknown")

        logger.info(f"가벼운 작업 시작: {job_id}, payload: {payload}")

        # 실패 유도 테스트
        if payload.get("fail"):
            logger.warning(f"가벼운 작업 실패 유도: {job_id}")
            raise Exception(f"의도적 실패: {job_id}")

        # 간단한 처리 (동시성 테스트를 위해 더 긴 시간)
        await asyncio.sleep(3.0)

        logger.info(f"가벼운 작업 완료: {job_id}")


async def default_job(job: Dict[str, Any]) -> None:
    """기본 작업 처리 (동시성 제한 적용)"""
    async with default_semaphore:
        payload = job.get("payload", {})
        job_id = job.get("id", "unknown")

        logger.info(f"기본 작업 시작: {job_id}, payload: {payload}")

        # 실패 유도 테스트
        if payload.get("fail"):
            logger.warning(f"기본 작업 실패 유도: {job_id}")
            raise Exception(f"의도적 실패: {job_id}")

        # 기본 처리
        await asyncio.sleep(1.0)

        logger.info(f"기본 작업 완료: {job_id}")


# 큐별 핸들러 매핑
HANDLERS = {
    "gpu_heavy": gpu_job,
    "light": light_job,
    "default": default_job,
}