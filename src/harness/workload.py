from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import AsyncIterator

from harness.adapters.base import DistributedStoreAdapter


@dataclass
class WorkloadSummary:
    total_puts: int = 0
    ok_puts: int = 0
    total_gets: int = 0
    ok_gets: int = 0
    timeouts: int = 0
    errors: int = 0


class WorkloadDriver:
    def __init__(
        self,
        adapter: DistributedStoreAdapter,
        key_prefix: str = "chaos",
        num_writers: int = 2,
        num_readers: int = 2,
        interval_s: float = 0.2,
    ) -> None:
        self.adapter = adapter
        self.key_prefix = key_prefix
        self.num_writers = num_writers
        self.num_readers = num_readers
        self.interval_s = interval_s

        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._write_seq = 0
        self._written_keys: list[str] = []
        self.summary = WorkloadSummary()

    async def _writer_loop(self, worker_id: int) -> None:
        while not self._stop_event.is_set():
            self._write_seq += 1
            seq = self._write_seq
            key = f"{self.key_prefix}/k{seq}"
            value = f"w{worker_id}-v{seq}"

            rec = await self.adapter.put(key, value)
            self.summary.total_puts += 1
            if rec.status == "OK":
                self.summary.ok_puts += 1
                self._written_keys.append(key)
            elif rec.status == "TIMEOUT":
                self.summary.timeouts += 1
            else:
                self.summary.errors += 1

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.interval_s)
            except asyncio.TimeoutError:
                pass

    async def _reader_loop(self, worker_id: int) -> None:
        idx = worker_id
        while not self._stop_event.is_set():
            if self._written_keys:
                key = self._written_keys[idx % len(self._written_keys)]
                idx += 1
                rec = await self.adapter.get(key)
                self.summary.total_gets += 1
                if rec.status == "OK":
                    self.summary.ok_gets += 1
                elif rec.status == "TIMEOUT":
                    self.summary.timeouts += 1
                else:
                    self.summary.errors += 1

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.interval_s)
            except asyncio.TimeoutError:
                pass

    async def start(self) -> None:
        self._stop_event.clear()
        self._tasks = [
            *[asyncio.create_task(self._writer_loop(i)) for i in range(self.num_writers)],
            *[asyncio.create_task(self._reader_loop(i)) for i in range(self.num_readers)],
        ]

    async def stop(self) -> WorkloadSummary:
        self._stop_event.set()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        return self.summary

    @asynccontextmanager
    async def running(self) -> AsyncIterator[WorkloadDriver]:
        await self.start()
        try:
            yield self
        finally:
            await self.stop()