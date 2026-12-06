import asyncio
import base64
import uuid

from app.audio.vad import VadEvent
from app.pipeline.orchestrator import Pipeline
from app.providers.base import ProviderError
from app.providers.fake import FakeSTT, FakeTranslation, FakeTTS
from app.providers.registry import Providers


class Collector:
    def __init__(self):
        self.events: list[dict] = []
        self.failures: list[tuple] = []

    async def send(self, event, droppable=False):
        self.events.append(event)

    def fail(self, code, message, retry):
        self.failures.append((code, message, retry))

    def types(self):
        return [e["type"] for e in self.events]


class RecordingHistory:
    def __init__(self):
        self.rows = []
        self.ended = []

    def add_utterance(self, **row):
        self.rows.append(row)

    def end_conversation(self, cid):
        self.ended.append(cid)


def make(providers=None, **opts):
    c, h = Collector(), RecordingHistory()
    options = {"source_lang": "en", "target_lang": "si", "tts": True, **opts}
    p = Pipeline(
        options=options,
        providers=providers or Providers(FakeSTT(), FakeTranslation(), FakeTTS()),
        send=c.send,
        fail=c.fail,
        history=h,
        conversation_id=uuid.uuid4(),
        timeout=2,
        drain_seconds=5,
        tts_chunk_bytes=4000,
    )
    return p, c, h


def speech(ms: int) -> bytes:
    return b"\x01\x00" * (16 * ms)


async def say(p: Pipeline, first_byte_ms: int, ms: int, fwd_offset: int = 0):
    """Simulate the VAD: segment starts, audio flows, segment ends."""
    start = VadEvent("speech_start", at_ms=first_byte_ms + 300, fwd_offset=fwd_offset, first_byte_ms=first_byte_ms)
    await p.on_audio(speech(ms), [start])
    await p.on_audio(b"", [VadEvent("speech_end", at_ms=first_byte_ms + ms, reason="silence")])


async def test_full_flow_order_and_content():
    p, c, h = make()
    await p.start()
    await say(p, first_byte_ms=1000, ms=1200)
    await p.finish()

    types = c.types()
    assert "transcript.partial" in types
    assert types.index("transcript.partial") < types.index("transcript.final") < types.index("translation.final")
    assert types.index("translation.final") < types.index("tts.audio")

    final = next(e for e in c.events if e["type"] == "transcript.final")
    trans = next(e for e in c.events if e["type"] == "translation.final")
    assert trans["utterance_id"] == final["utterance_id"]            # translation is linked to the utterance
    assert trans["text"].startswith("[si] ")
    assert (trans["source_lang"], trans["target_lang"]) == ("en", "si")
    assert final["start_ms"] == 1000                                  # mapped back to the client timeline
    assert final["end_ms"] == 1000 + 1200

    audio = [e for e in c.events if e["type"] == "tts.audio"]
    assert audio[-1]["final"] is True and audio[-1]["data"] == ""      # end-of-audio marker
    assert [a["index"] for a in audio] == list(range(len(audio)))
    assert all(len(base64.b64decode(a["data"])) % 2 == 0 for a in audio)  # PCM16 alignment kept

    assert len(h.rows) == 1
    assert h.rows[0]["source_text"] == final["text"] and h.rows[0]["translated_text"] == trans["text"]
    assert not c.failures


async def test_second_utterance_maps_to_its_own_segment_time():
    p, c, _ = make()
    await p.start()
    await say(p, first_byte_ms=1000, ms=1000)
    await say(p, first_byte_ms=9000, ms=800)
    await p.finish()
    finals = [e for e in c.events if e["type"] == "transcript.final"]
    assert [f["start_ms"] for f in finals] == [1000, 9000]


async def test_tts_disabled_means_no_audio_events():
    p, c, _ = make(tts=False)
    await p.start()
    await say(p, 0, 1000)
    await p.finish()
    assert "tts.audio" not in c.types() and "translation.final" in c.types()


class BrokenTranslation:
    async def translate(self, text, src, tgt):
        raise ProviderError("down", retryable=False)


async def test_translation_failure_is_one_error_not_a_dead_session():
    from app.providers.resilience import breakers
    breakers["translation"].success()
    p, c, h = make(providers=Providers(FakeSTT(), BrokenTranslation(), FakeTTS()))
    await p.start()
    await say(p, 0, 1000)
    await say(p, 5000, 1000)
    await p.finish()
    errs = [e for e in c.events if e["type"] == "error"]
    assert errs and errs[0]["code"] == "translation_failed"
    assert c.types().count("transcript.final") == 2                   # transcripts still flow
    assert len(h.rows) == 2 and h.rows[0]["translated_text"] is None  # still saved, untranslated
    assert not c.failures                                             # the session was NOT failed
    breakers["translation"].success()


class BrokenTTS:
    sample_rate = 16000

    async def synthesize(self, text, lang):
        raise ProviderError("down", retryable=False)
        yield b""


async def test_tts_failure_still_ends_the_audio_stream():
    from app.providers.resilience import breakers
    breakers["tts"].success()
    p, c, _ = make(providers=Providers(FakeSTT(), FakeTranslation(), BrokenTTS()))
    await p.start()
    await say(p, 0, 1000)
    await p.finish()
    assert any(e["type"] == "error" and e["code"] == "tts_failed" for e in c.events)
    assert [e for e in c.events if e["type"] == "tts.audio"][-1]["final"] is True
    assert "translation.final" in c.types()
    breakers["tts"].success()


async def test_target_language_speech_is_translated_back_to_source():
    class SiStt(FakeSTT):
        async def open_stream(self, *, language, candidates=None):
            return await super().open_stream(language="si-LK", candidates=candidates)

    p, c, _ = make(providers=Providers(SiStt(), FakeTranslation(), FakeTTS()))
    await p.start()
    await say(p, 0, 1000)
    await p.finish()
    trans = next(e for e in c.events if e["type"] == "translation.final")
    assert (trans["source_lang"], trans["target_lang"]) == ("si", "en")


async def test_abort_is_safe_and_idempotent():
    p, _, _ = make()
    await p.start()
    await p.abort()
    await p.abort()


async def test_latency_summary_present():
    p, _, _ = make()
    await p.start()
    await say(p, 0, 1000)
    await p.finish()
    s = p.summary()
    assert s["utterances"] == 1 and s["translated"] == 1
    assert "final_to_translation" in s["latency"]
