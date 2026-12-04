import uuid
from sqlalchemy import BigInteger, Float, ForeignKey, Index, String, Text, Uuid
from sqlalchemy.orm import Mapped, mapped_column
from app.db.base import Base


class Utterance(Base):
    __tablename__ = "utterances"
    __table_args__ = (Index("ix_utterances_conv_start", "conversation_id", "start_ms"),)

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    conversation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("conversations.id", ondelete="CASCADE")
    )
    speaker_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("speakers.id", ondelete="SET NULL"), nullable=True
    )
    start_ms: Mapped[int] = mapped_column(BigInteger)
    end_ms: Mapped[int] = mapped_column(BigInteger)
    source_text: Mapped[str] = mapped_column(Text)
    source_lang: Mapped[str | None] = mapped_column(String(10), nullable=True)
    translated_text: Mapped[str | None] = mapped_column(Text, nullable=True)
    target_lang: Mapped[str | None] = mapped_column(String(10), nullable=True)
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)