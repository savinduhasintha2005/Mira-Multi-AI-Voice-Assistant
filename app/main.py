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
    realtime = settings.APP_MODE in ("realtime", "all")
    if realtime:
        from app.providers.registry import validate_provider_config
        from app.services.history_writer import history_writer

        validate_provider_config()          # fail fast if PROVIDER=azure but keys are missing
        history_writer.start()
    yield
    if realtime:
        from app.providers.http import close_client
        from app.realtime.gateway import drain_sessions
        from app.services.history_writer import history_writer

        await drain_sessions()              # tell clients to reconnect
        await history_writer.stop()         # flush queued transcript lines to Postgres
        await close_client()
    await engine.dispose()
    await redis_client.aclose()


def create_app() -> FastAPI:
    app = FastAPI(title="Voice Translator", version="0.3.0", lifespan=lifespan)

    app.include_router(health.router)

    if settings.APP_MODE in ("api", "all"):
        app.include_router(api_router, prefix="/v1")

    if settings.APP_MODE in ("realtime", "all"):
        from app.realtime.gateway import router as realtime_router
        app.include_router(realtime_router)

    return app


app = create_app()
