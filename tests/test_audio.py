import pytest

from app.audio.ring_buffer import RingBuffer
from app.audio.validation import HEADER, FrameError, SequenceTracker, parse_frame
from app.audio.vad import VadSegmenter


def make_frame(seq: int, size: int = 3200) -> bytes:
    return HEADER.pack(seq, seq * 100) + b"\x00" * size


def test_parse_valid_frame():
    f = parse_frame(make_frame(7))
    assert f.seq == 7 and f.duration_ms == 100


@pytest.mark.parametrize("size", [0, 100, 700, 3840])
def test_parse_rejects_bad_sizes(size):
    with pytest.raises(FrameError):
        parse_frame(make_frame(0, size))


def test_sequence_gap_and_duplicate():
    t = SequenceTracker()
    assert t.check(0).gap == 0
    assert t.check(1).gap == 0
    assert t.check(4).gap == 2           # 2 and 3 were lost
    assert t.check(3).duplicate is True


def test_ring_buffer_keeps_only_recent_audio():
    rb = RingBuffer(max_ms=100)
    rb.append(b"\x01" * 3200)            # 100 ms
    rb.append(b"\x02" * 3200)            # another 100 ms
    assert rb.duration_ms == 100
    assert rb.tail(50) == b"\x02" * 1600


def test_silence_produces_no_vad_events():
    seg = VadSegmenter()
    assert seg.process(b"\x00" * 32000, 0) == []   # 1 s of silence
    assert seg.flush() == []