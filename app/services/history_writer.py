"""Asynchronous persistence of utterances.

Live output never waits for the database. Writes go through a queue with retries, so a short
database blip does not lose transcript lines (Section 9 of the PDF).
"""
import asyncio
import logging

log = logging.getLogger("history")


class NullHistory:
    """Used in tests and when persistence is not wanted."""

    def add_utterance(self, **row) -> None: ...
    def end_conversation(self, conversation_id) -> None: ...


class HistoryWriter:
    def __init__(self) -> None:
        self._q: asyncio.Queue = asyncio.Queue()
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="history_writer")

    def add_utterance(self, **row) -> None:
        self._q.put_nowait(("utterance", row))

    def end_conversation(self, conversation_id) -> None:
        self._q.put_nowait(("end", {"conversation_id": conversation_id}))

    async def stop(self, timeout: float = 10.0) -> None:
        if self._task is None:
            return
        self._q.put_nowait(("stop", {}))
        try:
            await asyncio.wait_for(self._task, timeout)
        except asyncio.TimeoutError:
            log.error("history writer did not drain in time; %d items lost", self._q.qsize())
            self._task.cancel()
        self._task = None

    async def _run(self) -> None:
        while True:
            kind, payload = await self._q.get()
            if kind == "stop":
                return
            await self._write_with_retry(kind, payload)

    async def _write_with_retry(self, kind: str, payload: dict) -> None:
        from sqlalchemy.exc import IntegrityError

        for attempt in range(5):
            try:
                await self._write(kind, payload)
                return
            except IntegrityError:
                log.warning("dropping %s: conversation no longer exists", kind)
                return
            except Exception:
                log.warning("history write failed (attempt %d)", attempt + 1, exc_info=True)
                await asyncio.sleep(min(2**attempt, 10))      # waits in place, so order is preserved
        log.error("giving up on %s write", kind)

    async def _write(self, kind: str, payload: dict) -> None:
        from sqlalchemy import func, update

        from app.db.models import Conversation, Utterance
        from app.db.session import SessionLocal

        async with SessionLocal() as db:
            if kind == "utterance":
                db.add(Utterance(**payload))
            else:
                await db.execute(
                    update(Conversation)
                    .where(Conversation.id == payload["conversation_id"])
                    .values(ended_at=func.now())
                )
            await db.commit()


history_writer = HistoryWriter()
