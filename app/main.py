from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.v1 import health
from app.api.v1.router import api_router
from app.cache.redis_client import redis_client
from app.core.config import settings
from app.core.logging import setup_logging
from app.db.session import engine


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    yield
    await engine.dispose()
    await redis_client.aclose()


def create_app() -> FastAPI:
    app = FastAPI(title="Voice Translator", version="0.1.0", lifespan=lifespan)

    app.include_router(health.router)                    # /healthz, /readyz
    app.include_router(api_router, prefix="/v1")         # /v1/...

    # Day 2: if settings.APP_MODE == "realtime": include the WebSocket gateway here.
    return app


app = create_app()