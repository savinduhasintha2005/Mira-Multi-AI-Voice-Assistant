"""Wires the stages together for ONE session.

    audio ──► [STT stream] ──► reader ──► partial/final events
                                  └────► translate queue ──► translator ──► translation.final
                                                                  └──► tts queue ──► speaker ──► tts.audio

Each stage is its own asyncio task joined by queues, so a slow translation or TTS call never
blocks audio intake.
"""
import asyncio
import base64
import logging
import time
import uuid
from typing import Awaitable, Callable

from app.audio.formats import BYTES_PER_MS
from app.audio.vad import VadEvent
from app.pipeline.metrics import LatencyStats
from app.pipeline.stages import FinalUtterance, SpeechJob
from app.providers import languages
from app.providers.base import ProviderError
from app.providers.registry import Providers
from app.providers.resilience import breakers, call, stream_call
from app.realtime.protocol import make_event

log = logging.getLogger("pipeline")

SendFn = Callable[..., Awaitable[None]]          # send(event, droppable=False)
FailFn = Callable[[str, str, bool], None]        # fail(code, message, retry)


class Pipeline:
    def __init__(
        self,
        *,
        options: dict,
        providers: Providers,
        send: SendFn,
        fail: FailFn,
        history,
        conversation_id,
        flush_ms: int = 600,
        timeout: float = 8.0,
        drain_seconds: float = 15.0,
        tts_chunk_bytes: int = 8192,
    ):
        self.p = providers
        self._send = send
        self._fail = fail
        self.history = history
        self.conversation_id = conversation_id
        self.source = options["source_lang"]
        self.target = options["target_lang"]
        self.tts_enabled = options.get("tts", True)
        self.detect = options.get("detect_language", False)
        self.flush_ms = flush_ms
        self.timeout = timeout
        self.drain_seconds = drain_seconds
        self.tts_chunk_bytes = tts_chunk_bytes - (tts_chunk_bytes % 2)

        self.latency = LatencyStats()
        self.counters = {"utterances": 0, "translated": 0, "translation_errors": 0, "tts_errors": 0}

        self._stt = None
        self._tr_q: asyncio.Queue = asyncio.Queue(maxsize=100)
        self._tts_q: asyncio.Queue = asyncio.Queue(maxsize=100)
        self._tasks: list[asyncio.Task] = []

        self._fed_ms = 0                          # total ms written to the STT stream
        self._segments: list[tuple[int, int]] = []  # (fed_ms at segment start, client ms of its first byte)
        self._current_utt: uuid.UUID | None = None
        self._t_speech_start: float | None = None
        self._partial_seen = True
        self._closed = False

    # ------------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        cands = None
        if self.detect:
            cands = [languages.locale(self.source), languages.locale(self.target)]
        self._stt = await call(
            breakers["stt"],
            lambda: self.p.stt.open_stream(language=languages.locale(self.source), candidates=cands),
            timeout=self.timeout,
            retries=1,
        )
        self._tasks = [
            asyncio.create_task(self._read_stt(), name="stt_reader"),
            asyncio.create_task(self._translate_loop(), name="translator"),
            asyncio.create_task(self._speak_loop(), name="speaker"),
        ]

    async def on_audio(self, forward: bytes, events: list[VadEvent]) -> None:
        """Called by the session for every audio chunk, with the VAD's decisions."""
        base_ms = self._fed_ms
        for ev in events:
            if ev.kind == "speech_start":
                self._segments.append((base_ms + ev.fwd_offset // BYTES_PER_MS, ev.first_byte_ms))
                self._segments = self._segments[-50:]
                self._t_speech_start = time.monotonic()
                self._partial_seen = False

        if forward:
            try:
                await self._stt.write(forward)
            except Exception as exc:
                log.exception("stt write failed")
                self._fail("stt_failed", "Speech recognition failed", True)
                raise ProviderError(str(exc)) from exc
            self._fed_ms += len(forward) // BYTES_PER_MS

        for ev in events:
            if ev.kind == "speech_end" and ev.reason != "max_length":
                await self._stt.end_utterance()
                self._fed_ms += self.flush_ms

    async def finish(self) -> None:
        """Graceful end: let in-flight work complete (bounded), then clean up."""
        deadline = time.monotonic() + self.drain_seconds
        try:
            await self._stt.close()
            await self._wait(self._tasks[0], deadline)          # STT reader drains
            await self._tr_q.put(None)
            await self._wait(self._tasks[1], deadline)          # translations drain
            await self._wait(self._tasks[2], deadline)          # speech drains
        except Exception:
            log.exception("pipeline finish error")
        finally:
            await self.abort()

    async def abort(self) -> None:
        if self._closed:
            return
        self._closed = True
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._stt:
            await self._stt.dispose()

    @staticmethod
    async def _wait(task: asyncio.Task, deadline: float) -> None:
        remaining = max(0.0, deadline - time.monotonic())
        done, _ = await asyncio.wait({task}, timeout=remaining)
        if not done:
            log.warning("task %s did not finish in time", task.get_name())
            task.cancel()

    def summary(self) -> dict:
        return {**self.counters, "latency": self.latency.summary()}

    # ------------------------------------------------------------------ helpers
    def _to_client_ms(self, offset_ms: int, duration_ms: int) -> tuple[int, int]:
        """Map a position in the audio fed to STT back to the client's timeline."""
        for fed_start, client_first in reversed(self._segments):
            if fed_start <= offset_ms:
                start = client_first + (offset_ms - fed_start)
                return start, start + duration_ms
        return offset_ms, offset_ms + duration_ms

    async def _record(self, stage: str, ms: float, utt_id: uuid.UUID | None) -> None:
        self.latency.record(stage, ms)
        await self._send(
            make_event("debug.latency", stage=stage, ms=round(ms), utterance_id=str(utt_id) if utt_id else None),
            droppable=True,
        )

    # ------------------------------------------------------------------ stage: STT results
    async def _read_stt(self) -> None:
        try:
            async for r in self._stt.results():
                if self._current_utt is None:
                    self._current_utt = uuid.uuid4()
                utt_id = self._current_utt
                start_ms, end_ms = self._to_client_ms(r.offset_ms, r.duration_ms)
                lang = r.language or languages.locale(self.source)

                if not r.is_final:
                    if not self._partial_seen and self._t_speech_start is not None:
                        self._partial_seen = True
                        await self._record("first_partial", (time.monotonic() - self._t_speech_start) * 1000, utt_id)
                    await self._send(
                        make_event(
                            "transcript.partial",
                            utterance_id=str(utt_id),
                            text=r.text,
                            language=lang,
                            speaker_id=r.speaker,
                            start_ms=start_ms,
                        ),
                        droppable=True,
                    )
                    continue

                self._partial_seen = True
                self._current_utt = None
                self.counters["utterances"] += 1
                await self._send(
                    make_event(
                        "transcript.final",
                        utterance_id=str(utt_id),
                        text=r.text,
                        language=lang,
                        speaker_id=r.speaker,
                        start_ms=start_ms,
                        end_ms=end_ms,
                        confidence=r.confidence,
                    )
                )
                await self._tr_q.put(
                    FinalUtterance(utt_id, r.text, lang, start_ms, end_ms, r.confidence, time.monotonic())
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("stt stream failed")
            self._fail("stt_failed", "Speech recognition stopped unexpectedly", True)

    # ------------------------------------------------------------------ stage: translation
    async def _translate_loop(self) -> None:
        while True:
            u = await self._tr_q.get()
            if u is None:
                break
            await self._translate_one(u)
        await self._tts_q.put(None)          # tell the speaker there is nothing more

    async def _translate_one(self, u: FinalUtterance) -> None:
        src, tgt = languages.pick_direction(u.language, self.source, self.target)
        translated: str | None = None
        try:
            translated = await call(
                breakers["translation"],
                lambda: self.p.translation.translate(u.text, src, tgt),
                timeout=self.timeout,
                retries=2,
            )
        except Exception as exc:
            self.counters["translation_errors"] += 1
            log.warning("translation failed: %s", exc)
            await self._send(
                make_event(
                    "error",
                    code="translation_failed",
                    message="Translation is temporarily unavailable",
                    retry=False,
                    utterance_id=str(u.id),
                )
            )
        else:
            self.counters["translated"] += 1
            now = time.monotonic()
            await self._send(
                make_event(
                    "translation.final",
                    utterance_id=str(u.id),
                    text=translated,
                    source_lang=src,
                    target_lang=tgt,
                )
            )
            await self._record("final_to_translation", (now - u.t_final) * 1000, u.id)
            if self.tts_enabled and translated.strip():
                await self._tts_q.put(SpeechJob(u.id, translated, tgt, now))

        # Persist asynchronously: this never delays live output.
        self.history.add_utterance(
            id=u.id,
            conversation_id=self.conversation_id,
            start_ms=u.start_ms,
            end_ms=u.end_ms,
            source_text=u.text,
            source_lang=src,
            translated_text=translated,
            target_lang=tgt,
            confidence=u.confidence,
        )

    # ------------------------------------------------------------------ stage: text-to-speech
    async def _speak_loop(self) -> None:
        while True:
            job = await self._tts_q.get()
            if job is None:
                break
            await self._speak_one(job)

    async def _speak_one(self, job: SpeechJob) -> None:
        index = 0
        buf = bytearray()
        first = True
        sample_rate = self.p.tts.sample_rate

        async def emit_chunk(data: bytes, final: bool = False) -> None:
            nonlocal index
            await self._send(
                make_event(
                    "tts.audio",
                    utterance_id=str(job.utterance_id),
                    index=index,
                    data=base64.b64encode(data).decode("ascii"),
                    encoding="pcm_s16le",
                    sample_rate=sample_rate,
                    final=final,
                )
            )
            index += 1

        try:
            async for chunk in stream_call(
                breakers["tts"],
                lambda: self.p.tts.synthesize(job.text, job.lang),
                timeout=self.timeout,
                retries=2,
            ):
                if first:
                    first = False
                    await self._record("translation_to_audio", (time.monotonic() - job.t_translated) * 1000, job.utterance_id)
                buf += chunk
                while len(buf) >= self.tts_chunk_bytes:
                    await emit_chunk(bytes(buf[: self.tts_chunk_bytes]))
                    del buf[: self.tts_chunk_bytes]
            if buf:
                await emit_chunk(bytes(buf))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.counters["tts_errors"] += 1
            log.warning("tts failed: %s", exc)
            await self._send(
                make_event(
                    "error",
                    code="tts_failed",
                    message="Spoken translation is temporarily unavailable",
                    retry=False,
                    utterance_id=str(job.utterance_id),
                )
            )
        finally:
            await emit_chunk(b"", final=True)      # the app always learns that this utterance's audio ended
