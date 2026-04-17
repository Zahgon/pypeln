import asyncio
import sys
import time
import traceback
import typing as tp

from pypeln import utils as pypeln_utils

from . import utils

T = tp.TypeVar("T")


PipelineException = pypeln_utils.PipelineException


class IterableQueue(asyncio.Queue, tp.Generic[T], tp.Iterable[T]):
    def __init__(self, maxsize: int = 0, total_sources: int = 1):
        super().__init__(maxsize=maxsize)

        self.namespace = utils.Namespace(
            remaining=total_sources, exception=False, force_stop=False
        )
        self.exception_queue: asyncio.Queue[PipelineException] = asyncio.Queue(
            maxsize=1
        )

    async def get(self) -> tp.Awaitable[T]:
        pass

    def _get_nowait(self) -> T:
        pass

    def __iter__(self) -> tp.Iterator[T]:
        while not self.is_done():
            try:
                x = self._get_nowait()
            except asyncio.QueueEmpty:
                time.sleep(pypeln_utils.TIMEOUT)
                continue

            yield x

    async def __aiter__(self) -> tp.AsyncIterator[T]:
        while not self.is_done():
            x = await self.get()

            if isinstance(x, pypeln_utils.Continue):
                continue
            elif isinstance(x, pypeln_utils.Done):
                self.namespace.remaining -= 1
                continue

            yield x

    def is_done(self):
        pass

    async def worker_done(self):
        pass

    def worker_done_nowait(self):
        pass

    async def stop(self):
        pass

    def stop_nowait(self):
        pass

    async def kill(self):
        pass

    def kill_nowait(self):
        pass

    async def raise_exception(self, exception: BaseException):
        pass

    def raise_exception_nowait(self, exception: BaseException):
        pass

    def get_pipeline_exception(self, exception: BaseException) -> PipelineException:
        pass


class OutputQueues(tp.List[IterableQueue[T]], tp.Generic[T]):
    async def put(self, x: T):
        for queue in self:
            await queue.put(x)

    def put_nowait(self, x: T):
        pass

    async def worker_done(self):
        pass

    def worker_done_nowait(self):
        pass

    async def stop(self):
        pass

    def stop_nowait(self):
        pass

    async def kill(self):
        pass

    def kill_nowait(self):
        pass
