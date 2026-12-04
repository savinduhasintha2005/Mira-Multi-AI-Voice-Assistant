from app.audio.formats import BYTES_PER_MS


class RingBuffer:
    """Keeps only the most recent `max_ms` of audio."""

    def __init__(self, max_ms: int = 5000):
        self._max_bytes = max_ms * BYTES_PER_MS
        self._buf = bytearray()

    def append(self, pcm: bytes) -> None:
        self._buf += pcm
        excess = len(self._buf) - self._max_bytes
        if excess > 0:
            del self._buf[:excess]

    def tail(self, ms: int) -> bytes:
        n = ms * BYTES_PER_MS
        if n >= len(self._buf):
            return bytes(self._buf)
        return bytes(self._buf[-n:])

    @property
    def duration_ms(self) -> int:
        return len(self._buf) // BYTES_PER_MS

    def clear(self) -> None:
        self._buf.clear()