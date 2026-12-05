import struct
import time
from dataclasses import dataclass

from app.audio.formats import BYTES_PER_MS, MAX_CHUNK_BYTES, MIN_CHUNK_BYTES

HEADER = struct.Struct(">IQ")        # seq (uint32), timestamp_ms (uint64)
HEADER_SIZE = HEADER.size            # 12


class FrameError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class AudioFrame:
    seq: int
    ts_ms: int
    pcm: bytes

    @property
    def duration_ms(self) -> int:
        return len(self.pcm) // BYTES_PER_MS


def parse_frame(data: bytes) -> AudioFrame:
    """Reject malformed frames early (cheap checks only)."""
    if len(data) <= HEADER_SIZE:
        raise FrameError("invalid_frame", "Frame is too short")

    seq, ts_ms = HEADER.unpack_from(data)
    pcm = data[HEADER_SIZE:]
    n = len(pcm)
    if n < MIN_CHUNK_BYTES or n > MAX_CHUNK_BYTES or n % MIN_CHUNK_BYTES != 0:
        raise FrameError(
            "invalid_frame",
            f"Audio payload must be 20-100 ms in 20 ms steps (640-3200 bytes, multiple of 640); got {n}",
        )
    return AudioFrame(seq=seq, ts_ms=ts_ms, pcm=pcm)


@dataclass
class SeqVerdict:
    gap: int = 0               # how many frames were skipped before this one
    duplicate: bool = False    # seq already seen / out of order


class SequenceTracker:
    def __init__(self) -> None:
        self.expected: int | None = None

    def check(self, seq: int) -> SeqVerdict:
        if self.expected is None or seq == self.expected:
            self.expected = seq + 1
            return SeqVerdict()
        if seq > self.expected:
            gap = seq - self.expected
            self.expected = seq + 1
            return SeqVerdict(gap=gap)
        return SeqVerdict(duplicate=True)


class RateGuard:
    """Blocks clients that send audio much faster than real time.

    Allowed audio = (elapsed seconds x max_ratio) + burst allowance.
    """

    def __init__(self, max_ratio: float = 1.5, burst_ms: int = 3000):
        self.max_ratio = max_ratio
        self.burst_ms = burst_ms
        self._t0: float | None = None
        self._received_ms = 0

    def allow(self, duration_ms: int) -> bool:
        now = time.monotonic()

        if self._t0 is None:
            self._t0 = now

        self._received_ms += duration_ms

        elapsed_ms = (now - self._t0) * 1000
        allowed_ms = elapsed_ms * self.max_ratio + self.burst_ms

        result = self._received_ms <= allowed_ms

        print(
            f"[RateGuard DEBUG] "
            f"duration={duration_ms}ms | "
            f"received={self._received_ms}ms | "
            f"elapsed={elapsed_ms:.2f}ms | "
            f"allowed={allowed_ms:.2f}ms | "
            f"result={result}"
        )

        return result