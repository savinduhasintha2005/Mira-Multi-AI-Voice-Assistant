"""Whole-session test: real VAD + real Session + fake providers, no network."""
import asyncio
import json
import random
import struct
import uuid

from app.audio.validation import HEADER
from app.realtime.session import Session
from app.realtime.store import NullStore
from tests.test_session import FakeWS, END, START
from tests.test_vad_forward import noise, silence


class Hist:
    def __init__(self):
        self.rows, self.ended = [], []

    def add_utterance(self, **r):
        self.rows.append(r)

    def end_conversation(self, c):
        self.ended.append(c)


async def test_two_spoken_sentences_end_to_end():
    ws, hist = FakeWS(), Hist()
    # 1 s silence, 1.5 s "speech", 1.5 s pause, 1.2 s "speech", 1.5 s silence
    pcm = silence(1000) + noise(1500) + silence(1500) + noise(1200) + silence(1500)

    ws.push_json({**START, "tts": True})
    for i in range(0, len(pcm), 3200):
        seq = i // 3200
        ws.push_bytes(HEADER.pack(seq, seq * 100) + pcm[i : i + 3200])
    ws.push_json(END)

    s = Session(ws, user_id=uuid.uuid4(), conversation_id=uuid.uuid4(), default_source="en",
                default_target="si", store=NullStore(), history=hist)
    await asyncio.wait_for(s.run(), timeout=15)

    types = [e["type"] for e in ws.sent]
    assert types[0] == "session.ready" and types[-1] == "session.ended"
    assert types.count("transcript.final") == 2
    assert types.count("translation.final") == 2
    assert "tts.audio" in types
    assert len(hist.rows) == 2 and len(hist.ended) == 1
    ended = ws.sent[-1]
    assert ended["stats"]["pipeline"]["utterances"] == 2
    assert ws.closed_with == 1000
