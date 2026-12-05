
import argparse
import asyncio
import json
import time
import wave
import httpx
import websockets
import struct


# --------------------------------------------------
# 1. Load and validate WAV audio
# --------------------------------------------------

def load_wav(path: str) -> bytes:
    with wave.open(path, "rb") as wav:
        sample_rate = wav.getframerate()
        channels = wav.getnchannels()
        sample_width = wav.getsampwidth()

        if sample_rate != 16000:
            raise ValueError(
                f"Expected 16000 Hz audio, got {sample_rate} Hz"
            )

        if channels != 1:
            raise ValueError(
                f"Expected mono audio, got {channels} channels"
            )

        if sample_width != 2:
            raise ValueError(
                f"Expected 16-bit PCM audio, got {sample_width * 8}-bit"
            )

        pcm = wav.readframes(wav.getnframes())

    print(f"Audio loaded: {len(pcm)} bytes")
    print(f"Sample rate: {sample_rate} Hz")
    print(f"Channels: {channels}")
    print("Audio format: PCM S16LE")

    return pcm


# --------------------------------------------------
# 2. Login or register and create conversation
# --------------------------------------------------

async def login_and_create_conversation(
    base: str,
    email: str,
    password: str,
    src: str,
    tgt: str,
):
    async with httpx.AsyncClient(
        base_url=base,
        timeout=30.0,
    ) as client:

        # Login
        response = await client.post(
            "/v1/auth/login",
            json={
                "email": email,
                "password": password,
            },
        )

        # Register if account does not exist
        if response.status_code == 401:
            response = await client.post(
                "/v1/auth/register",
                json={
                    "email": email,
                    "password": password,
                },
            )

            # Handle an already-registered account
            if response.status_code == 409:
                response = await client.post(
                    "/v1/auth/login",
                    json={
                        "email": email,
                        "password": password,
                    },
                )

        if response.status_code not in (200, 201):
            raise RuntimeError(
                f"Authentication failed: "
                f"{response.status_code} - {response.text}"
            )

        auth_data = response.json()
        token = auth_data["access_token"]

        print("Authentication: Successful")

        # Create conversation
        response = await client.post(
            "/v1/conversations",
            headers={
                "Authorization": f"Bearer {token}",
            },
            json={
                "source_lang": src,
                "target_lang": tgt,
                "settings": {},
            },
        )

        if response.status_code != 201:
            raise RuntimeError(
                f"Conversation creation failed: "
                f"{response.status_code} - {response.text}"
            )

        conversation_data = response.json()
        conv_id = conversation_data["id"]

        print("Conversation: Created")
        print("Conversation ID:", conv_id)

        return token, conv_id


# --------------------------------------------------
# 3. Stream audio chunks through WebSocket
# --------------------------------------------------


async def stream(
    ws,
    pcm: bytes,
    chunk_ms: int,
    fast: bool = False,
    drop: bool = False,
):
    if chunk_ms < 20 or chunk_ms > 100 or chunk_ms % 20 != 0:
        raise ValueError("chunk_ms must be 20-100 ms in 20 ms steps")

    sample_rate = 16000
    bytes_per_sample = 2
    channels = 1

    bytes_per_ms = sample_rate * bytes_per_sample * channels // 1000
    chunk_size = bytes_per_ms * chunk_ms

    total_chunks = (len(pcm) + chunk_size - 1) // chunk_size

    print("PCM length:", len(pcm))
    print("Chunk size:", chunk_size)
    print("Calculated chunks:", total_chunks)

    print(f"Streaming audio: {total_chunks} chunks")
    print(f"Chunk duration: {chunk_ms} ms")
    print(f"Fast mode: {fast}")
    print(f"Drop mode: {drop}")

    sent_chunks = 0
    dropped_chunks = 0

    start_time = time.monotonic()

    for index, offset in enumerate(range(0, len(pcm), chunk_size)):
        chunk = pcm[offset:offset + chunk_size]

        # Skip every 10th frame in drop mode.
        if drop and (index + 1) % 10 == 0:
            dropped_chunks += 1
            continue

        # Pad the final incomplete audio frame to a multiple of 640 bytes.
        remainder = len(chunk) % 640
        if remainder:
            padding = 640 - remainder
            chunk += b"\x00" * padding

        # Frame header:
        # 4 bytes: sequence number (uint32)
        # 8 bytes: timestamp in milliseconds (uint64)
        timestamp_ms = index * chunk_ms
        header = struct.pack(">IQ", index, timestamp_ms)

        # Send header + PCM payload.
        frame = header + chunk
        await ws.send(frame)

        sent_chunks += 1

        actual_duration_ms = len(chunk) / bytes_per_ms

        if index < 35:
            print(
                f"[CLIENT DEBUG] chunk={index} "
                f"audio={actual_duration_ms:.2f}ms "
                f"before_sleep={time.monotonic() - start_time:.4f}s"
            )

        if not fast:
            await asyncio.sleep(actual_duration_ms / 1000)

            if index < 35:
                print(
                    f"[CLIENT DEBUG] chunk={index} "
                    f"after_sleep={time.monotonic() - start_time:.4f}s"
                )

    elapsed = time.monotonic() - start_time

    print("Audio streaming completed")
    print("Sent chunks:", sent_chunks)
    print("Dropped chunks:", dropped_chunks)
    print(f"Streaming time: {elapsed:.2f} seconds")

# --------------------------------------------------
# 4. Receive and display WebSocket events
# --------------------------------------------------

async def print_events(ws, t0: float):
    try:
        async for message in ws:
            elapsed = time.monotonic() - t0

            if isinstance(message, bytes):
                print(
                    f"[{elapsed:.2f}s] "
                    f"Received binary message: {len(message)} bytes"
                )
                continue

            try:
                event = json.loads(message)

                print(
                    f"[{elapsed:.2f}s] "
                    f"EVENT: {json.dumps(event, ensure_ascii=False)}"
                )

            except json.JSONDecodeError:
                print(
                    f"[{elapsed:.2f}s] "
                    f"MESSAGE: {message}"
                )

    except websockets.ConnectionClosed as exc:
        print(
            f"WebSocket closed: "
            f"code={exc.code}, reason={exc.reason}"
        )


# --------------------------------------------------
# 5. Main function
# --------------------------------------------------

async def main():
    parser = argparse.ArgumentParser(
        description="Mira AI Voice Assistant WebSocket Test"
    )

    parser.add_argument(
        "wav",
        help="Path to a 16kHz mono PCM WAV file",
    )

    parser.add_argument(
        "--base",
        default="http://localhost:8000",
    )

    parser.add_argument(
        "--email",
        default="tester@example.com",
    )

    parser.add_argument(
        "--password",
        default="password123",
    )

    parser.add_argument(
        "--src",
        default="en",
    )

    parser.add_argument(
        "--tgt",
        default="si",
    )

    parser.add_argument(
        "--chunk-ms",
        type=int,
        default=100,
    )

    parser.add_argument(
        "--fast",
        action="store_true",
        help="Send audio without real-time delays",
    )

    parser.add_argument(
        "--drop",
        action="store_true",
        help="Simulate dropped audio chunks",
    )

    args = parser.parse_args()

    # Load audio
    pcm = load_wav(args.wav)

    # Add 1.5 seconds of silence
    pcm += b"\x00" * (32 * 1500)

    # Authenticate and create conversation
    token, conv_id = await login_and_create_conversation(
        args.base,
        args.email,
        args.password,
        args.src,
        args.tgt,
    )

    # Convert HTTP URL to WebSocket URL
    ws_base = args.base.replace("http", "ws", 1)

    url = (
        f"{ws_base}/v1/realtime"
        f"?conversation_id={conv_id}"
        f"&token={token}"
    )

    print("Connecting to WebSocket...")

    # Connect to WebSocket
    async with websockets.connect(
        url,
        max_size=None,
    ) as ws:

        print("WebSocket connected")

        # Start session
        await ws.send(
            json.dumps({
                "type": "session.start",
                "version": 1,
                "source_lang": args.src,
                "target_lang": args.tgt,
                "my_voice": False,
                "audio": {
                    "encoding": "pcm_s16le",
                    "sample_rate": 16000,
                    "channels": 1,
                },
            })
        )

        print("Session started")

        # Start receiving events
        t0 = time.monotonic()

        printer = asyncio.create_task(
            print_events(ws, t0)
        )

        try:
            # Stream audio
            await stream(
                ws,
                pcm,
                args.chunk_ms,
                args.fast,
                args.drop,
            )

            # End session
            await ws.send(
                json.dumps({
                    "type": "session.end",
                    "version": 1,
                })
            )

            print("Session end message sent")

            # Allow the server to finish sending events.
            await printer

        except Exception:
            printer.cancel()
            await asyncio.gather(
                printer,
                return_exceptions=True,
            )
            raise


# --------------------------------------------------
# 6. Application entry point
# --------------------------------------------------

if __name__ == "__main__":
    asyncio.run(main())
