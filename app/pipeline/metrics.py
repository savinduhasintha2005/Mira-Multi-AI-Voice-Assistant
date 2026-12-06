import logging
from collections import defaultdict

log = logging.getLogger("pipeline.metrics")

# Design targets from Section 1 of the PDF (to be validated with load tests).
TARGETS_MS = {
    "first_partial": 1000,        # first partial text under 1 s after speech starts
    "final_to_translation": 2000, # translated text about 2 s after a sentence ends
}


class LatencyStats:
    """Tiny per-session latency recorder (count / average / max per stage)."""

    def __init__(self) -> None:
        self._values: dict[str, list[float]] = defaultdict(list)

    def record(self, stage: str, ms: float) -> None:
        self._values[stage].append(ms)
        target = TARGETS_MS.get(stage)
        if target and ms > target:
            log.warning("stage %s took %.0f ms (target %d ms)", stage, ms, target)
        else:
            log.info("stage %s took %.0f ms", stage, ms)

    def summary(self) -> dict:
        return {
            stage: {
                "count": len(v),
                "avg_ms": round(sum(v) / len(v)),
                "max_ms": round(max(v)),
            }
            for stage, v in self._values.items()
            if v
        }
