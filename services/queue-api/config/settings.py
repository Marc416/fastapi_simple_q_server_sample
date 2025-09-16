import os
from dotenv import load_dotenv

load_dotenv()

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DEFAULT_QUEUE = os.getenv("DEFAULT_QUEUE", "default")
IDEMPOTENCY_TTL_S = int(os.getenv("IDEMPOTENCY_TTL_S", "600"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
VISIBILITY_TMO_S = int(os.getenv("VISIBILITY_TMO_S", "120"))
BACKOFF_BASE_S = int(os.getenv("BACKOFF_BASE_S", "5"))
KNOWN_QUEUES = os.getenv("KNOWN_QUEUES", "gpu_heavy,light,default").split(",")