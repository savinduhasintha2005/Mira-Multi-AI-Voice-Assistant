import httpx

_client: httpx.AsyncClient | None = None


def get_client() -> httpx.AsyncClient:
    """One shared client (connection pooling keeps per-call latency low)."""
    global _client
    if _client is None:
        _client = httpx.AsyncClient(
            timeout=httpx.Timeout(15.0, connect=3.0),
            limits=httpx.Limits(max_connections=50, max_keepalive_connections=20),
        )
    return _client


async def close_client() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None
