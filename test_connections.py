
import asyncio
import os

from dotenv import load_dotenv
from sqlalchemy.ext.asyncio import create_async_engine
import redis.asyncio as redis

load_dotenv()


async def main():

    # Test PostgreSQL
    print("Testing PostgreSQL...")

    engine = create_async_engine(os.getenv("DATABASE_URL"))

    async with engine.connect() as connection:
        result = await connection.exec_driver_sql("SELECT 1")
        print("PostgreSQL connected:", result.scalar())

    await engine.dispose()

    # Test Redis
    print("\nTesting Redis...")

    client = redis.from_url(os.getenv("REDIS_URL"))

    response = await client.ping()
    print("Redis connected:", response)

    await client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
