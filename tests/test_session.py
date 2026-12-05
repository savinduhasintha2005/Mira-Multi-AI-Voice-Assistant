import asyncio
import json
import uuid

from app.audio.validation import HEADER
from app.realtime.session import Session
from app.realtime.store import NullStore


class FakeWS:
    """Just enough of a WebSocket for Session."""

    def __init__(self):
        self.incoming: asyncio.Queue = asyncio.Queue()
        self.sent: list[dict] = []
        self.closed_with: int | None = None

    def push_json(self, obj):
        self.incoming.put_nowait({"type": "websocket.receive", "text": json.dumps(obj)})

    def push_bytes(self, data: bytes):
        self.incoming.put_nowait({"type": "websocket.receive", "bytes": data})

    async def receive(self):
        return await self.incoming.get()

    async def send_json(self, data):
        self.sent.append(data)

    async def send_bytes(self, data):
        pass

    async def close(self, code: int = 1000):
        self.closed_with = code
        self.incoming.put_nowait({"type": "websocket.disconnect"})


START = {"type": "session.start", "version": 1, "source_lang": "en", "target_lang": "si"}
END = {"type": "session.end", "version": 1}


def frame(seq: int, size: int = 3200) -> bytes:
    return HEADER.pack(seq, seq * 100) + b"\x00" * size


async def run(ws: FakeWS) -> None:
    s = Session(
        ws,
        user_id=uuid.uuid4(),
        conversation_id=uuid.uuid4(),
        default_source="en",
        default_target="si",
        store=NullStore(),
    )
    await asyncio.wait_for(s.run(), timeout=5)


async def test_start_then_end():
    ws = FakeWS()
    ws.push_json(START)
    ws.push_json(END)
    await run(ws)
    assert [e["type"] for e in ws.sent] == ["session.ready", "session.ended"]
    assert ws.closed_with == 1000


async def test_audio_before_start_is_rejected():
    ws = FakeWS()
    ws.push_bytes(frame(0))
    ws.push_json(END)
    await run(ws)
    assert ws.sent[0]["type"] == "error"
    assert ws.sent[0]["code"] == "session_not_started"


async def test_invalid_frame_reports_error():
    ws = FakeWS()
    ws.push_json(START)
    ws.push_bytes(b"too-short-frame")
    ws.push_json(END)
    await run(ws)
    codes = [e.get("code") for e in ws.sent if e["type"] == "error"]
    assert "invalid_frame" in codes


async def test_sequence_gap_is_counted():
    ws = FakeWS()
    ws.push_json(START)
    for seq in (0, 1, 3):                # frame 2 is missing
        ws.push_bytes(frame(seq))
    ws.push_json(END)
    await run(ws)
    ended = [e for e in ws.sent if e["type"] == "session.ended"][0]
    assert ended["stats"]["frames_received"] == 3
    assert ended["stats"]["frames_dropped"] == 1


async def test_rate_limit_closes_session():
    ws = FakeWS()
    ws.push_json(START)
    for seq in range(40):                # 4 s of audio sent instantly
        ws.push_bytes(frame(seq))
    await run(ws)
    assert any(e.get("code") == "rate_limited" for e in ws.sent)
    assert ws.closed_with == 1008
