"""Fake providers: the whole pipeline runs with NO cloud keys. Great for development and tests."""
import asyncio
import math
import struct
from typing import AsyncIterator, Sequence

from app.audio.formats import BYTES_PER_MS
from app.providers.base import SttResult


class FakeSttStream:
    def __init__(self, language: str):
        self._language = language
        self._q: asyncio.Queue = asyncio.Queue()
        self._fed_ms = 0
        self._utt_start_ms = 0
        self._utt_ms = 0
        self._partial_sent = False
        self._count = 0
        self.closed = False

    async def write(self, pcm: bytes) -> None:
        if self._utt_ms == 0:
            self._utt_start_ms = self._fed_ms
        ms = len(pcm) // BYTES_PER_MS
        self._fed_ms += ms
        self._utt_ms += ms
        if not self._partial_sent and self._utt_ms >= 500:
            self._partial_sent = True
            self._q.put_nowait(
                SttResult("this is", False, self._language, self._utt_start_ms, self._utt_ms)
            )

    async def end_utterance(self) -> None:
        if self._utt_ms == 0:
            return
        self._count += 1
        self._q.put_nowait(
            SttResult(
                f"this is fake transcript number {self._count}",
                True,
                self._language,
                self._utt_start_ms,
                self._utt_ms,
                0.9,
            )
        )
        self._fed_ms += 600            # mirror the silence the pipeline appends
        self._utt_ms = 0
        self._partial_sent = False

    async def close(self) -> None:
        self.closed = True
        self._q.put_nowait(None)

    async def results(self) -> AsyncIterator[SttResult]:
        while True:
            item = await self._q.get()
            if item is None:
                return
            if isinstance(item, Exception):
                raise item
            yield item

    async def dispose(self) -> None:
        pass


class FakeSTT:
    async def open_stream(self, *, language: str, candidates: Sequence[str] | None = None):
        return FakeSttStream(language)


class FakeTranslation:
    async def translate(self, text: str, src: str, tgt: str) -> str:
        return f"[{tgt}] {text}"


class FakeTTS:
    sample_rate = 16000

    async def synthesize(self, text: str, lang: str) -> AsyncIterator[bytes]:
        """A 440 Hz beep, 40 ms per character, in 100 ms pieces."""
        total = int(self.sample_rate * 0.04 * max(1, len(text)))
        samples = (
            struct.pack("<h", int(8000 * math.sin(2 * math.pi * 440 * i / self.sample_rate)))
            for i in range(total)
        )
        buf = b"".join(samples)
        step = 3200
        for i in range(0, len(buf), step):
            await asyncio.sleep(0)
            yield buf[i : i + step]
