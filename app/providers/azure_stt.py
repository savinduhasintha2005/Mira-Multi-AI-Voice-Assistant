"""Azure Speech-to-Text (streaming) through the Speech SDK.

The SDK calls our callbacks on ITS OWN threads, so every result is handed to the asyncio loop
with call_soon_threadsafe. Everything else stays on the event loop.
"""
import asyncio
import json
import logging
from typing import AsyncIterator, Sequence

import azure.cognitiveservices.speech as speechsdk

from app.audio.formats import BYTES_PER_MS
from app.core.config import settings
from app.providers.base import ProviderError, SttResult

log = logging.getLogger("providers.azure_stt")
TICKS_PER_MS = 10_000          # the SDK reports offsets in 100-nanosecond ticks


class AzureSttStream:
    def __init__(self, language: str, candidates: Sequence[str] | None, flush_ms: int):
        self._loop = asyncio.get_running_loop()
        self._language = language
        self._flush_bytes = flush_ms * BYTES_PER_MS
        self._results: asyncio.Queue = asyncio.Queue()
        self._auto_detect = bool(candidates and len(candidates) > 1)
        self._disposed = False

        cfg = speechsdk.SpeechConfig(
            subscription=settings.AZURE_SPEECH_KEY, region=settings.AZURE_SPEECH_REGION
        )
        cfg.output_format = speechsdk.OutputFormat.Detailed      # includes confidence scores

        fmt = speechsdk.audio.AudioStreamFormat(samples_per_second=16000, bits_per_sample=16, channels=1)
        self._push = speechsdk.audio.PushAudioInputStream(stream_format=fmt)
        audio = speechsdk.audio.AudioConfig(stream=self._push)

        if self._auto_detect:
            auto = speechsdk.languageconfig.AutoDetectSourceLanguageConfig(languages=list(candidates))
            self._rec = speechsdk.SpeechRecognizer(
                speech_config=cfg, audio_config=audio, auto_detect_source_language_config=auto
            )
        else:
            cfg.speech_recognition_language = language
            self._rec = speechsdk.SpeechRecognizer(speech_config=cfg, audio_config=audio)

        self._rec.recognizing.connect(self._on_recognizing)
        self._rec.recognized.connect(self._on_recognized)
        self._rec.canceled.connect(self._on_canceled)
        self._rec.session_stopped.connect(lambda evt: self._put(None))

    async def start(self) -> None:
        await self._loop.run_in_executor(None, self._rec.start_continuous_recognition)

    # ---- SDK thread -> asyncio loop ------------------------------------------------------
    def _put(self, item) -> None:
        try:
            self._loop.call_soon_threadsafe(self._results.put_nowait, item)
        except RuntimeError:
            pass                                   # loop already closed

    def _lang_of(self, result) -> str:
        if self._auto_detect:
            try:
                return speechsdk.AutoDetectSourceLanguageResult(result).language or self._language
            except Exception:
                return self._language
        return self._language

    def _on_recognizing(self, evt) -> None:
        r = evt.result
        if not r.text:
            return
        self._put(
            SttResult(
                text=r.text,
                is_final=False,
                language=self._lang_of(r),
                offset_ms=int(getattr(r, "offset", 0)) // TICKS_PER_MS,
                duration_ms=int(getattr(r, "duration", 0)) // TICKS_PER_MS,
            )
        )

    def _on_recognized(self, evt) -> None:
        r = evt.result
        if r.reason != speechsdk.ResultReason.RecognizedSpeech or not r.text.strip():
            return                                 # NoMatch / empty: ignore
        confidence = None
        try:
            raw = r.properties.get(speechsdk.PropertyId.SpeechServiceResponse_JsonResult)
            confidence = json.loads(raw)["NBest"][0]["Confidence"]
        except Exception:
            pass
        self._put(
            SttResult(
                text=r.text,
                is_final=True,
                language=self._lang_of(r),
                offset_ms=int(getattr(r, "offset", 0)) // TICKS_PER_MS,
                duration_ms=int(getattr(r, "duration", 0)) // TICKS_PER_MS,
                confidence=confidence,
            )
        )

    def _on_canceled(self, evt) -> None:
        d = evt.cancellation_details
        if d.reason == speechsdk.CancellationReason.Error:
            log.error("azure stt canceled: %s %s", d.error_code, d.error_details)
            self._put(ProviderError(f"STT error: {d.error_details}", retryable=False, code="stt_error"))
        self._put(None)

    # ---- SttStream interface -------------------------------------------------------------
    async def write(self, pcm: bytes) -> None:
        self._push.write(pcm)                      # non-blocking: just queues bytes

    async def end_utterance(self) -> None:
        """Append silence so Azure finalises the sentence now instead of waiting."""
        self._push.write(b"\x00" * self._flush_bytes)

    async def close(self) -> None:
        self._push.close()                         # Azure finalises what is left, then session_stopped

    async def results(self) -> AsyncIterator[SttResult]:
        while True:
            item = await self._results.get()
            if item is None:
                return
            if isinstance(item, Exception):
                raise item
            yield item

    async def dispose(self) -> None:
        if self._disposed:
            return
        self._disposed = True
        try:
            self._push.close()
            await self._loop.run_in_executor(None, self._rec.stop_continuous_recognition)
        except Exception:
            log.debug("dispose error", exc_info=True)


class AzureSTT:
    async def open_stream(self, *, language: str, candidates: Sequence[str] | None = None):
        stream = AzureSttStream(language, candidates, settings.STT_SILENCE_FLUSH_MS)
        try:
            await stream.start()
        except Exception as exc:
            raise ProviderError(f"Could not start Azure STT: {exc}", retryable=True, code="stt_start") from exc
        return stream
