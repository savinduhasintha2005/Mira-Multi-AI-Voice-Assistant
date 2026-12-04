import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class ConversationCreate(BaseModel):
    source_lang: str = Field(examples=["en"], min_length=2, max_length=10)
    target_lang: str = Field(examples=["si"], min_length=2, max_length=10)
    settings: dict = Field(default_factory=dict)  # e.g. {"my_voice": false}


class ConversationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    source_lang: str
    target_lang: str
    started_at: datetime
    ended_at: datetime | None
    settings: dict


class UtteranceOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    speaker_id: uuid.UUID | None
    start_ms: int
    end_ms: int
    source_text: str
    source_lang: str | None
    translated_text: str | None
    target_lang: str | None
    confidence: float | None