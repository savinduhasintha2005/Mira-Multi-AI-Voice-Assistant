from dataclasses import dataclass

import webrtcvad

from app.audio.formats import BYTES_PER_MS, FRAME_BYTES, FRAME_MS, SAMPLE_RATE
from app.audio.ring_buffer import RingBuffer


@dataclass
class VadEvent:
    kind: str                       # "speech_start" | "speech_end"
    at_ms: int                      # client timeline
    reason: str = ""                # silence | max_length | stream_end | continued
    segment: bytes | None = None    # only on speech_end
    # --- Day 3: lets the pipeline map STT timestamps back to the client timeline ---
    fwd_offset: int = 0             # speech_start: bytes of forward audio BEFORE this segment's first byte
    first_byte_ms: int = 0          # speech_start: client time of the segment's first byte

    @property
    def segment_ms(self) -> int | None:
        return None if self.segment is None else len(self.segment) // BYTES_PER_MS


class VadSegmenter:
    """Cuts audio into speech segments AND decides which audio is forwarded to STT.

    After each process() call, take_forward() returns the audio that should be sent to
    speech-to-text: pre-roll + speech + a short silence tail. Pure silence is never forwarded,
    so you do not pay for it.
    """

    def __init__(
        self,
        aggressiveness: int = 2,
        start_ms: int = 60,
        end_ms: int = 500,
        preroll_ms: int = 300,
        max_segment_ms: int = 30_000,
    ):
        self._vad = webrtcvad.Vad(aggressiveness)
        self._start_frames = start_ms // FRAME_MS
        self._end_frames = end_ms // FRAME_MS
        self._preroll_ms = preroll_ms
        self._max_bytes = max_segment_ms * BYTES_PER_MS

        self._ring = RingBuffer(max_ms=5000)
        self._speaking = False
        self._speech_run = 0
        self._silence_run = 0
        self._segment = bytearray()
        self._fwd = bytearray()
        self._last_ms = 0

    @property
    def speaking(self) -> bool:
        return self._speaking

    def take_forward(self) -> bytes:
        out = bytes(self._fwd)
        self._fwd.clear()
        return out

    def process(self, pcm: bytes, ts_ms: int) -> list[VadEvent]:
        events: list[VadEvent] = []
        for i in range(0, len(pcm), FRAME_BYTES):
            frame = pcm[i : i + FRAME_BYTES]
            if len(frame) < FRAME_BYTES:
                break
            t = ts_ms + (i // FRAME_BYTES) * FRAME_MS
            self._last_ms = t + FRAME_MS
            self._ring.append(frame)
            is_speech = self._vad.is_speech(frame, SAMPLE_RATE)

            if not self._speaking:
                self._speech_run = self._speech_run + 1 if is_speech else 0
                if self._speech_run >= self._start_frames:
                    self._speaking = True
                    self._silence_run = 0
                    lookback = self._speech_run * FRAME_MS + self._preroll_ms
                    self._segment = bytearray(self._ring.tail(lookback))
                    start_at = t - (self._speech_run - 1) * FRAME_MS
                    events.append(
                        VadEvent(
                            "speech_start",
                            at_ms=start_at,
                            fwd_offset=len(self._fwd),
                            first_byte_ms=self._last_ms - len(self._segment) // BYTES_PER_MS,
                        )
                    )
                    self._fwd += self._segment
                    self._speech_run = 0
                continue

            self._segment += frame
            self._fwd += frame
            self._silence_run = 0 if is_speech else self._silence_run + 1

            if self._silence_run >= self._end_frames:
                end_at = self._last_ms - self._silence_run * FRAME_MS
                events.append(self._finish("silence", end_at))
                self._speaking = False
            elif len(self._segment) >= self._max_bytes:
                events.append(self._finish("max_length", self._last_ms))
                events.append(
                    VadEvent(
                        "speech_start",
                        at_ms=self._last_ms,
                        reason="continued",
                        fwd_offset=len(self._fwd),
                        first_byte_ms=self._last_ms,
                    )
                )
                self._silence_run = 0
        return events

    def flush(self) -> list[VadEvent]:
        if not self._speaking:
            return []
        self._speaking = False
        return [self._finish("stream_end", self._last_ms)]

    def _finish(self, reason: str, end_ms: int) -> VadEvent:
        seg = bytes(self._segment)
        self._segment = bytearray()
        return VadEvent("speech_end", at_ms=end_ms, reason=reason, segment=seg)
