from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.cache.redis_client import redis_client
from app.db.session import get_db

router = APIRouter()


@router.get("/healthz")
async def healthz():
    """Liveness: is the process up?"""
    return {"status": "alive"}


@router.get("/readyz")
async def readyz(db: AsyncSession = Depends(get_db)):
    """Readiness: can it actually serve traffic? (DB and Redis reachable)"""
    try:
        await db.execute(text("SELECT 1"))
        await redis_client.ping()
    except Exception:
        raise HTTPException(status_code=503, detail="not ready")
    return {"status": "ready"}