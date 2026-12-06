"""Language codes, locales and voices. Add a language by adding one line to each table."""

LOCALES = {"en": "en-US", "si": "si-LK", "ta": "ta-LK"}

# Verify these names in the Azure voice list for YOUR region before relying on them.
VOICES = {
    "en": "en-US-JennyNeural",
    "si": "si-LK-ThiliniNeural",
    "ta": "ta-LK-SaranyaNeural",
}


def base(code: str | None) -> str:
    """'en-US' -> 'en', 'SI' -> 'si'."""
    return (code or "").split("-")[0].lower()


def locale(code: str) -> str:
    b = base(code)
    return LOCALES.get(b, code)


def voice(code: str) -> str:
    b = base(code)
    if b not in VOICES:
        raise ValueError(f"No TTS voice configured for language '{code}'")
    return VOICES[b]


def pick_direction(detected: str | None, source: str, target: str) -> tuple[str, str]:
    """Return (from, to) language codes for one utterance.

    A two-way conversation: if the speaker used the TARGET language, translate back into the SOURCE.
    """
    d = base(detected)
    if d and d == base(target) and d != base(source):
        return base(target), base(source)
    return base(source), base(target)
