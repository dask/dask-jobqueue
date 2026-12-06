import asyncio
from contextlib import suppress
from time import time

import pytest

from dask.distributed import Client

from dask_jobqueue.runner import AsyncCommWorld, AsyncRunner
from dask_jobqueue.slurm import SLURMRunner


@pytest.mark.asyncio
async def test_runner_shared_kwargs():
    commworld = AsyncCommWorld()
    sched_opts = {"dashboard_address": ":8788"}
    worker_opts = {"interface": "eth0"}

    runner = AsyncRunner(
        commworld,
        asynchronous=True,
        interface="ib0",
        protocol="tcp",
        scheduler_options=sched_opts,
        worker_options=worker_opts,
    )

    assert runner.scheduler_options == {
        "interface": "ib0",
        "protocol": "tcp",
        "dashboard_address": ":8788",
    }
    assert runner.worker_options == {
        "interface": "eth0",
        "protocol": "tcp",
    }
    # Caller option dicts are not mutated
    assert sched_opts == {"dashboard_address": ":8788"}
    assert worker_opts == {"interface": "eth0"}


@pytest.mark.asyncio
async def test_slurm_runner_interface_kwarg(monkeypatch):
    monkeypatch.setenv("SLURM_PROCID", "0")
    monkeypatch.setenv("SLURM_NTASKS", "3")
    monkeypatch.setenv("SLURM_JOB_ID", "12345")

    runner = SLURMRunner(interface="ib0", asynchronous=True)
    assert runner.scheduler_options["interface"] == "ib0"
    assert runner.worker_options["interface"] == "ib0"
    assert str(runner.scheduler_options["scheduler_file"]) == "scheduler-12345.json"
    assert str(runner.worker_options["scheduler_file"]) == "scheduler-12345.json"

    sched_opts = {"interface": "eth0"}
    worker_opts = {}
    runner_override = SLURMRunner(
        interface="ib0",
        scheduler_options=sched_opts,
        worker_options=worker_opts,
        asynchronous=True,
    )
    assert runner_override.scheduler_options["interface"] == "eth0"
    assert runner_override.worker_options["interface"] == "ib0"
    assert sched_opts == {"interface": "eth0"}
    assert worker_opts == {}


@pytest.mark.asyncio
async def test_runner():
    commworld = AsyncCommWorld()

    async def run_code(commworld):
        with suppress(SystemExit):
            async with AsyncRunner(commworld, asynchronous=True) as runner:
                async with Client(runner, asynchronous=True) as c:
                    start = time()
                    while len(c.scheduler_info()["workers"]) != 2:
                        assert time() < start + 10
                        await asyncio.sleep(0.2)

                    assert await c.submit(lambda x: x + 1, 10).result() == 11
                    assert await c.submit(lambda x: x + 1, 20).result() == 21

    await asyncio.gather(*[run_code(commworld) for _ in range(4)])
