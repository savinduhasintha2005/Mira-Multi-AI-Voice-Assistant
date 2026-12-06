"""Provider contracts. The pipeline only ever talks to these interfaces (layering rule from the PDF)."""
from dataclasses import dataclass
from typing import AsyncIterator, Protocol, Sequence


class ProviderError(Exception):
    def __init__(self, message: str, *, retryable: bool = False, code: str = "provider_error"):
        super().__init__(message)
        self.retryable = retryable
        self.code = code


class CircuitOpenError(ProviderError):
    def __init__(self, name: str):
        super().__init__(f"{name} is temporarily unavailable", retryable=False, code="circuit_open")


@dataclass(frozen=True)
class SttResult:
    text: str
    is_final: bool
    language: str | None = None       # detected or configured locale, e.g. "en-US"
    offset_ms: int = 0                # position inside the audio fed to the STT stream
    duration_ms: int = 0
    confidence: float | None = None
    speaker: str | None = None        # Day 4: filled by diarization


class SttStream(Protocol):
    """One live recognition stream per session."""

    async def write(self, pcm: bytes) -> None: ...
    async def end_utterance(self) -> None: ...      # force a final result for what was sent so far
    async def close(self) -> None: ...              # no more audio; results() ends after the last result
    def results(self) -> AsyncIterator[SttResult]: ...
    async def dispose(self) -> None: ...            # release SDK resources (safe to call twice)


class STTProvider(Protocol):
    async def open_stream(
        self, *, language: str, candidates: Sequence[str] | None = None
    ) -> SttStream: ...


class TranslationProvider(Protocol):
    async def translate(self, text: str, src: str, tgt: str) -> str: ...


class TTSProvider(Protocol):
    sample_rate: int

    def synthesize(self, text: str, lang: str) -> AsyncIterator[bytes]: ...   # raw PCM16 mono chunks
