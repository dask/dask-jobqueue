import asyncio
from contextlib import suppress

import pytest

from dask.distributed import Client

from dask_jobqueue.runner import AsyncCommWorld, AsyncRunner


@pytest.mark.asyncio
async def test_runner():
    commworld = AsyncCommWorld()

    async def run_code(commworld):
        with suppress(SystemExit):
            async with AsyncRunner(commworld, asynchronous=True) as runner:
                async with Client(runner, asynchronous=True) as c:
                    await c.wait_for_workers(2, timeout=10)
                    info = await c.scheduler.identity()
                    assert len(info["workers"]) == 2

                    assert await c.submit(lambda x: x + 1, 10).result() == 11
                    assert await c.submit(lambda x: x + 1, 20).result() == 21

    await asyncio.gather(*[run_code(commworld) for _ in range(4)])
