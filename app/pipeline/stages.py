"""Stage contracts: the small data objects that flow between pipeline stages."""
import uuid
from dataclasses import dataclass


@dataclass
class FinalUtterance:
    """Output of the STT stage, input of the translation stage."""
    id: uuid.UUID
    text: str
    language: str            # detected or configured, e.g. "en-US"
    start_ms: int            # client timeline
    end_ms: int
    confidence: float | None
    t_final: float           # time.monotonic() when the final transcript arrived


@dataclass
class SpeechJob:
    """Output of the translation stage, input of the TTS stage."""
    utterance_id: uuid.UUID
    text: str
    lang: str
    t_translated: float
