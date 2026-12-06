"""
Day 3 test client: streams a WAV, prints live transcript + translation, saves the spoken translation.

  python scripts/ws_day3.py tests/fixtures/audio/pauses.wav
  python scripts/ws_day3.py clip.wav --src en --tgt si
  python scripts/ws_day3.py clip.wav --no-tts            # text only
  python scripts/ws_day3.py clip.wav --detect            # try spoken-language detection

WAV must be 16 kHz, mono, 16-bit. Spoken translations are written to ./out/utt_N.wav
"""
import argparse
import asyncio
import base64
import json
import struct
import time
import wave
from pathlib import Path

import httpx
import websockets

HEADER = struct.Struct(">IQ")


def load_pcm(path: str) -> bytes:
    with wave.open(path, "rb") as w:
        if (w.getframerate(), w.getnchannels(), w.getsampwidth()) != (16000, 1, 2):
            raise SystemExit(
                "WAV must be 16 kHz, mono, 16-bit. Convert with:\n"
                "  ffmpeg -i input.m4a -ar 16000 -ac 1 -c:a pcm_s16le clip.wav"
            )
        return w.readframes(w.getnframes())


def save_wav(path: Path, pcm: bytes, rate: int) -> None:
    path.parent.mkdir(exist_ok=True)
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(pcm)


async def get_token_and_conversation(base: str, email: str, password: str, src: str, tgt: str):
    async with httpx.AsyncClient(base_url=base) as c:
        r = await c.post("/v1/auth/login", json={"email": email, "password": password})
        if r.status_code == 401:
            r = await c.post("/v1/auth/register", json={"email": email, "password": password})
        r.raise_for_status()
        token = r.json()["access_token"]
        r = await c.post(
            "/v1/conversations",
            headers={"Authorization": f"Bearer {token}"},
            json={"source_lang": src, "target_lang": tgt},
        )
        r.raise_for_status()
        return token, r.json()["id"]


async def receive(ws, out_dir: Path, t0: float) -> None:
    audio: dict[str, bytearray] = {}
    rate: dict[str, int] = {}
    n_saved = 0
    texts: dict[str, str] = {}

    def ts() -> str:
        return f"[{time.monotonic() - t0:6.2f}s]"

    try:
        async for raw in ws:
            ev = json.loads(raw)
            kind = ev["type"]
            if kind == "session.ready":
                print(f"{ts()} ready  (src={ev['settings']['source_lang']} -> tgt={ev['settings']['target_lang']})")
            elif kind == "transcript.partial":
                print(f"{ts()}   ...  {ev['text']}")
            elif kind == "transcript.final":
                texts[ev["utterance_id"]] = ev["text"]
                print(f"{ts()} HEARD  {ev['text']}   ({ev['language']}, {ev['start_ms']}-{ev['end_ms']} ms)")
            elif kind == "translation.final":
                print(f"{ts()} TRANS  {ev['text']}   ({ev['source_lang']} -> {ev['target_lang']})")
            elif kind == "tts.audio":
                u = ev["utterance_id"]
                audio.setdefault(u, bytearray()).extend(base64.b64decode(ev["data"]))
                rate[u] = ev["sample_rate"]
                if ev["final"]:
                    n_saved += 1
                    path = out_dir / f"utt_{n_saved}.wav"
                    save_wav(path, bytes(audio.pop(u)), rate[u])
                    print(f"{ts()} AUDIO  saved {path}")
            elif kind == "debug.latency":
                print(f"{ts()}   latency {ev['stage']}: {ev['ms']} ms")
            elif kind == "debug.vad":
                print(f"{ts()}   vad {ev['state']} at={ev['at_ms']}ms {ev['reason']}")
            elif kind == "debug.stats":
                pass
            elif kind == "error":
                print(f"{ts()} ERROR  {ev['code']}: {ev['message']}")
            elif kind == "session.ended":
                print(f"{ts()} ended  {json.dumps(ev['stats'].get('pipeline', {}))}")
            else:
                print(f"{ts()} {kind}")
    except websockets.ConnectionClosed:
        pass
    print(f"closed: code={ws.close_code}")


async def stream(ws, pcm: bytes, chunk_ms: int) -> None:
    chunk_bytes = 32 * chunk_ms
    next_t = time.monotonic()
    for idx in range(len(pcm) // chunk_bytes):
        chunk = pcm[idx * chunk_bytes : (idx + 1) * chunk_bytes]
        await ws.send(HEADER.pack(idx, idx * chunk_ms) + chunk)
        next_t += chunk_ms / 1000
        delay = next_t - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        else:
            next_t = time.monotonic()      # fell behind: never burst


async def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("wav")
    p.add_argument("--base", default="http://localhost:8000")
    p.add_argument("--email", default="tester@example.com")
    p.add_argument("--password", default="password123")
    p.add_argument("--src", default="en")
    p.add_argument("--tgt", default="si")
    p.add_argument("--chunk-ms", type=int, default=100)
    p.add_argument("--no-tts", action="store_true")
    p.add_argument("--detect", action="store_true")
    p.add_argument("--out", default="out")
    a = p.parse_args()

    pcm = load_pcm(a.wav) + b"\x00" * (32 * 1500)      # trailing silence closes the last segment
    token, conv_id = await get_token_and_conversation(a.base, a.email, a.password, a.src, a.tgt)
    url = f"{a.base.replace('http', 'ws', 1)}/v1/realtime?conversation_id={conv_id}&token={token}"
    print(f"conversation {conv_id}")

    async with websockets.connect(url, max_size=None) as ws:
        await ws.send(json.dumps({
            "type": "session.start", "version": 1,
            "source_lang": a.src, "target_lang": a.tgt,
            "tts": not a.no_tts, "detect_language": a.detect,
            "audio": {"encoding": "pcm_s16le", "sample_rate": 16000, "channels": 1},
        }))
        t0 = time.monotonic()
        reader = asyncio.create_task(receive(ws, Path(a.out), t0))
        await stream(ws, pcm, a.chunk_ms)
        try:
            await ws.send(json.dumps({"type": "session.end", "version": 1}))
        except websockets.ConnectionClosed:
            pass
        await reader

    print(f"\nSaved transcript lines can be read back with:  GET /v1/conversations/{conv_id}/utterances")


asyncio.run(main())
