import asyncio
import logging
import time
import uuid

from fastapi import APIRouter, WebSocket
from jose import JWTError

from app.core.security import decode_token
from app.db.models import Conversation, User
from app.db.session import SessionLocal
from app.realtime.session import Session
from app.realtime.store import RedisSessionStore
from app.services.history_writer import history_writer

log = logging.getLogger("realtime.gateway")
router = APIRouter()

active_sessions: set[Session] = set()
_store = RedisSessionStore()


@router.websocket("/v1/realtime")
async def realtime(ws: WebSocket, conversation_id: uuid.UUID, token: str):
    # 1) Authenticate BEFORE accepting. A bad token never gets a socket.
    try:
        payload = decode_token(token)
        if payload.get("type") != "access":
            raise ValueError("not an access token")
        user_id = uuid.UUID(payload["sub"])
    except (JWTError, KeyError, ValueError):
        await ws.close(code=1008)
        return

    # 2) The user must exist and own the conversation.
    async with SessionLocal() as db:
        user = await db.get(User, user_id)
        conv = await db.get(Conversation, conversation_id)
        if not user or user.deleted_at or not conv or conv.user_id != user.id:
            await ws.close(code=1008)
            return
        source_lang, target_lang = conv.source_lang, conv.target_lang

    # 3) Accept and hand over to the session.
    await ws.accept()
    session = Session(
        ws,
        user_id=user_id,
        conversation_id=conversation_id,
        default_source=source_lang,
        default_target=target_lang,
        store=_store,
        history=history_writer,          # Day 3: utterances are saved asynchronously
    )
    active_sessions.add(session)
    try:
        await session.run()
    finally:
        active_sessions.discard(session)


async def drain_sessions(timeout: float = 5.0) -> None:
    """On deploy/shutdown: tell clients to reconnect, then wait briefly."""
    for s in list(active_sessions):
        s.fail("server_restarting", "Server is restarting, reconnect shortly", retry=True, close_code=1012)
    deadline = time.monotonic() + timeout
    while active_sessions and time.monotonic() < deadline:
        await asyncio.sleep(0.1)
