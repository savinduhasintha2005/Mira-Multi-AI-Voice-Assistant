import asyncio
import logging
import secrets
import time
import uuid

from pydantic import ValidationError

from app.audio.formats import MAX_CHUNK_MS, MIN_CHUNK_MS
from app.audio.validation import FrameError, RateGuard, SequenceTracker, parse_frame
from app.audio.vad import VadEvent, VadSegmenter
from app.core.config import settings
from app.pipeline.orchestrator import Pipeline
from app.providers.registry import get_providers
from app.realtime.backpressure import SENTINEL, BackpressureQueue
from app.realtime.protocol import (
    PROTOCOL_VERSION,
    SessionStart,
    make_event,
    parse_client_message,
)
from app.services.history_writer import NullHistory

log = logging.getLogger("realtime.session")


class Session:
    def __init__(
        self,
        ws,
        *,
        user_id,
        conversation_id,
        default_source,
        default_target,
        store,
        history=None,
        providers=None,
    ):
        self.ws = ws
        self.id = uuid.uuid4().hex
        self.user_id = user_id
        self.conversation_id = conversation_id
        self.default_source = default_source
        self.default_target = default_target
        self.store = store
        self.history = history or NullHistory()
        self._providers = providers

        self.state = "connected"          # connected -> streaming -> ending
        self.connected_at = time.monotonic()
        self.started_at = 0.0
        self.last_audio_at = 0.0

        self.audio_q = BackpressureQueue(maxsize=100, max_consecutive_drops=50)
        self.out_q = BackpressureQueue(maxsize=200, max_consecutive_drops=100)
        self.seq = SequenceTracker()
        self.rate = RateGuard()
        self.segmenter: VadSegmenter | None = None
        self.pipeline: Pipeline | None = None
        self.options: dict = {}
        self.resume_token = ""

        self.stats = {
            "frames_received": 0,
            "frames_dropped": 0,
            "invalid_frames": 0,
            "out_of_order": 0,
            "audio_ms": 0,
        }
        self._failing = False
        self._closed = False
        self.close_code = 1000

    # ------------------------------------------------------------------ run
    async def run(self) -> None:
        tasks = [
            asyncio.create_task(self._guard(self._receiver()), name="receiver"),
            asyncio.create_task(self._guard(self._processor()), name="processor"),
            asyncio.create_task(self._guard(self._watchdog()), name="watchdog"),
        ]
        sender = asyncio.create_task(self._sender(), name="sender")
        try:
            await sender
        finally:
            self._closed = True
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self.pipeline:
                await self.pipeline.abort()
            if self.state != "connected":
                self.history.end_conversation(self.conversation_id)
            await self.store.delete(self.id)
            log.info("session %s closed (code %s) stats=%s", self.id, self.close_code, self.snapshot())

    async def _guard(self, coro) -> None:
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("session task crashed")
            self.fail("internal_error", "Internal error", retry=True)

    # --------------------------------------------------------------- helpers
    def snapshot(self) -> dict:
        return {
            **self.stats,
            "backpressure_drops": self.audio_q.total_dropped,
            "queue_depth": self.audio_q.qsize(),
        }

    def emit(self, event: dict) -> None:
        if not self.out_q.offer(event) and self.out_q.overloaded:
            self.fail("slow_client", "Client is not reading events fast enough", close_code=1008)

    def emit_critical(self, event: dict) -> None:
        self.out_q.put_force(event)

    async def send_event(self, event: dict, *, droppable: bool = False) -> None:
        """Used by the pipeline. Droppable events (partials, debug) may be skipped under load.
        Everything else WAITS for room, so transcript lines and audio are never silently lost."""
        if droppable:
            self.emit(event)
            return
        while self.out_q.qsize() >= self.out_q.maxsize and not (self._failing or self._closed):
            await asyncio.sleep(0.02)
        if not self._closed:
            self.emit_critical(event)

    def error(self, code: str, message: str, retry: bool = False) -> None:
        self.emit_critical(make_event("error", code=code, message=message, retry=retry))

    def fail(self, code: str, message: str, *, retry: bool = False, close_code: int = 1011) -> None:
        if self._failing:
            return
        self._failing = True
        self.close_code = close_code
        self.error(code, message, retry)
        self.out_q.put_force(SENTINEL)

    def _pipeline_fail(self, code: str, message: str, retry: bool) -> None:
        self.fail(code, message, retry=retry)

    # --------------------------------------------------------------- sender
    async def _sender(self) -> None:
        try:
            while True:
                item = await self.out_q.get()
                if item is SENTINEL:
                    break
                try:
                    if isinstance(item, (bytes, bytearray)):
                        await self.ws.send_bytes(bytes(item))
                    else:
                        await self.ws.send_json(item)
                except Exception:
                    break
        finally:
            try:
                await self.ws.close(code=self.close_code)
            except Exception:
                pass

    # ------------------------------------------------------------- receiver
    async def _receiver(self) -> None:
        try:
            while not self._failing and self.state != "ending":
                msg = await self.ws.receive()
                if msg["type"] == "websocket.disconnect":
                    break
                if msg.get("text") is not None:
                    await self._on_text(msg["text"])
                elif msg.get("bytes") is not None:
                    self._on_audio(msg["bytes"])
        finally:
            self.audio_q.put_force(SENTINEL)

    async def _on_text(self, raw: str) -> None:
        try:
            msg = parse_client_message(raw)
        except ValidationError as exc:
            first = exc.errors()[0]
            where = ".".join(str(p) for p in first["loc"])
            self.error("bad_message", f"{where}: {first['msg']}" if where else first["msg"])
            return

        if msg.version != PROTOCOL_VERSION:
            self.error("unsupported_version", f"Supported protocol version is {PROTOCOL_VERSION}")
            return

        if isinstance(msg, SessionStart):
            await self._on_start(msg)
        else:
            self.state = "ending"

    async def _on_start(self, msg: SessionStart) -> None:
        if self.state != "connected":
            self.error("already_started", "session.start was already received")
            return

        self.options = {
            "source_lang": msg.source_lang or self.default_source,
            "target_lang": msg.target_lang or self.default_target,
            "my_voice": msg.my_voice,
            "tts": msg.tts,
            "detect_language": msg.detect_language,
            "audio": msg.audio.model_dump(),
        }

        # Start the pipeline BEFORE announcing readiness: "ready" must mean "usable".
        self.pipeline = Pipeline(
            options=self.options,
            providers=self._providers or get_providers(),
            send=self.send_event,
            fail=self._pipeline_fail,
            history=self.history,
            conversation_id=self.conversation_id,
            flush_ms=settings.STT_SILENCE_FLUSH_MS,
            timeout=settings.PROVIDER_TIMEOUT_SECONDS,
            drain_seconds=settings.PIPELINE_DRAIN_SECONDS,
            tts_chunk_bytes=settings.TTS_CHUNK_BYTES,
        )
        try:
            await self.pipeline.start()
        except Exception:
            log.exception("could not start pipeline")
            self.pipeline = None
            self.fail("provider_unavailable", "Speech service is unavailable", retry=True)
            return

        self.segmenter = VadSegmenter(aggressiveness=settings.VAD_AGGRESSIVENESS)
        self.resume_token = secrets.token_urlsafe(24)
        now = time.monotonic()
        self.started_at = now
        self.last_audio_at = now
        self.state = "streaming"

        self.emit_critical(
            make_event(
                "session.ready",
                session_id=self.id,
                settings=self.options,
                resume_token=self.resume_token,
                limits={
                    "chunk_ms_min": MIN_CHUNK_MS,
                    "chunk_ms_max": MAX_CHUNK_MS,
                    "frame_header_bytes": 12,
                    "max_session_seconds": settings.MAX_SESSION_SECONDS,
                    "max_realtime_ratio": self.rate.max_ratio,
                },
            )
        )
        await self.store.save(
            self.id,
            {
                "user_id": str(self.user_id),
                "conversation_id": str(self.conversation_id),
                "resume_token": self.resume_token,
                "options": self.options,
            },
        )

    def _on_audio(self, data: bytes) -> None:
        if self._failing:
            return
        if self.state != "streaming":
            self._bad_frame("session_not_started", "Send session.start before audio")
            return
        try:
            frame = parse_frame(data)
        except FrameError as exc:
            self._bad_frame(exc.code, exc.message)
            return

        verdict = self.seq.check(frame.seq)
        if verdict.duplicate:
            self.stats["out_of_order"] += 1
            return
        self.stats["frames_dropped"] += verdict.gap

        if not self.rate.allow(frame.duration_ms):
            self.fail("rate_limited", "Audio is arriving faster than real time", close_code=1008)
            return

        self.stats["frames_received"] += 1
        self.stats["audio_ms"] += frame.duration_ms
        self.last_audio_at = time.monotonic()

        if not self.audio_q.offer(frame) and self.audio_q.overloaded:
            self.fail("overloaded", "Server is overloaded, retry shortly", retry=True, close_code=1013)

    def _bad_frame(self, code: str, message: str) -> None:
        self.stats["invalid_frames"] += 1
        n = self.stats["invalid_frames"]
        if n <= 5:
            self.error(code, message)
        if n > 50:
            self.fail("too_many_invalid_frames", "Too many malformed frames", close_code=1008)

    # ------------------------------------------------------------ processor
    async def _processor(self) -> None:
        last_stats = time.monotonic()
        while True:
            frame = await self.audio_q.get()
            if frame is SENTINEL:
                break
            events = self.segmenter.process(frame.pcm, frame.ts_ms)
            forward = self.segmenter.take_forward()
            for ev in events:
                self._emit_vad(ev)
            await self.pipeline.on_audio(forward, events)

            now = time.monotonic()
            if now - last_stats >= 3:
                last_stats = now
                self.emit(make_event("debug.stats", **self.snapshot()))

        # Input is over (client ended or disconnected): finalise the last segment, then drain.
        if self.segmenter and self.pipeline:
            events = self.segmenter.flush()
            for ev in events:
                self._emit_vad(ev)
            await self.pipeline.on_audio(b"", events)
            await self.pipeline.finish()

        stats = self.snapshot()
        if self.pipeline:
            stats["pipeline"] = self.pipeline.summary()
        self.emit_critical(make_event("session.ended", session_id=self.id, stats=stats))
        self.out_q.put_force(SENTINEL)

    def _emit_vad(self, ev: VadEvent) -> None:
        self.emit(
            make_event(
                "debug.vad",
                state=ev.kind,
                at_ms=ev.at_ms,
                reason=ev.reason,
                segment_ms=ev.segment_ms,
            )
        )

    # ------------------------------------------------------------- watchdog
    async def _watchdog(self) -> None:
        last_touch = time.monotonic()
        while not self._failing:
            await asyncio.sleep(1)
            now = time.monotonic()

            if self.state == "connected" and now - self.connected_at > settings.START_TIMEOUT_SECONDS:
                self.fail("start_timeout", "session.start was not received in time", close_code=1008)
            elif self.state == "streaming":
                if now - self.started_at > settings.MAX_SESSION_SECONDS:
                    self.fail("session_too_long", "Maximum session length reached", close_code=1008)
                elif now - self.last_audio_at > settings.IDLE_TIMEOUT_SECONDS:
                    self.fail("idle_timeout", "No audio received for too long", close_code=1000)
                elif now - last_touch >= 20:
                    last_touch = now
                    await self.store.touch(self.id)
