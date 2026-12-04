import json
import logging

from app.cache.redis_client import redis_client

log = logging.getLogger("realtime.store")
TTL_SECONDS = 60


class RedisSessionStore:
    async def save(self, session_id: str, data: dict) -> None:
        try:
            await redis_client.set(f"session:{session_id}", json.dumps(data), ex=TTL_SECONDS)
        except Exception:
            log.warning("redis save failed", exc_info=True)

    async def touch(self, session_id: str) -> None:
        try:
            await redis_client.expire(f"session:{session_id}", TTL_SECONDS)
        except Exception:
            log.warning("redis touch failed", exc_info=True)

    async def delete(self, session_id: str) -> None:
        try:
            await redis_client.delete(f"session:{session_id}")
        except Exception:
            log.warning("redis delete failed", exc_info=True)


class NullStore:
    """No-op store for unit tests."""

    async def save(self, session_id: str, data: dict) -> None: ...
    async def touch(self, session_id: str) -> None: ...
    async def delete(self, session_id: str) -> None: ...