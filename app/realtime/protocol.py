from typing import Annotated, Literal, Union

from pydantic import BaseModel, Field, TypeAdapter

PROTOCOL_VERSION = 1


class AudioFormat(BaseModel):
    encoding: Literal["pcm_s16le"] = "pcm_s16le"
    sample_rate: Literal[16000] = 16000
    channels: Literal[1] = 1


class SessionStart(BaseModel):
    type: Literal["session.start"]
    version: int = PROTOCOL_VERSION
    source_lang: str | None = Field(default=None, min_length=2, max_length=10)
    target_lang: str | None = Field(default=None, min_length=2, max_length=10)
    my_voice: bool = False
    tts: bool = True                     # Day 3: false = text only (the user muted playback)
    detect_language: bool = False        # Day 3: best-effort spoken-language detection
    audio: AudioFormat = Field(default_factory=AudioFormat)
    resume_token: str | None = None


class SessionEnd(BaseModel):
    type: Literal["session.end"]
    version: int = PROTOCOL_VERSION


ClientMessage = Annotated[Union[SessionStart, SessionEnd], Field(discriminator="type")]
_adapter = TypeAdapter(ClientMessage)


def parse_client_message(raw: str) -> SessionStart | SessionEnd:
    return _adapter.validate_json(raw)


def make_event(type_: str, **payload) -> dict:
    return {"type": type_, "version": PROTOCOL_VERSION, **payload}
