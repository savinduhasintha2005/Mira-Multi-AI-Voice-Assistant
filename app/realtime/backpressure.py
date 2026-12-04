import asyncio


class _Sentinel:
    def __repr__(self) -> str:
        return "SENTINEL"


SENTINEL = _Sentinel()   # "no more items" marker


class BackpressureQueue:
    """Bounded queue that drops (never blocks) when full.

    - offer():     normal items; returns False if dropped because the queue is full
    - put_force(): control items (errors, sentinel) that must never be dropped
    - overloaded:  True after too many drops in a row -> caller should close the session
    """

    def __init__(self, maxsize: int, max_consecutive_drops: int):
        self._q: asyncio.Queue = asyncio.Queue()
        self.maxsize = maxsize
        self.max_consecutive_drops = max_consecutive_drops
        self.consecutive_drops = 0
        self.total_dropped = 0

    def offer(self, item) -> bool:
        if self._q.qsize() >= self.maxsize:
            self.consecutive_drops += 1
            self.total_dropped += 1
            return False
        self.consecutive_drops = 0
        self._q.put_nowait(item)
        return True

    def put_force(self, item) -> None:
        self._q.put_nowait(item)

    async def get(self):
        return await self._q.get()

    def qsize(self) -> int:
        return self._q.qsize()

    @property
    def overloaded(self) -> bool:
        return self.consecutive_drops >= self.max_consecutive_drops