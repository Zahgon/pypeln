import multiprocessing
import sys
import traceback
import typing as tp
from multiprocessing.queues import Empty, Queue

from pypeln import utils as pypeln_utils

from . import utils

T = tp.TypeVar("T")


PipelineException = pypeln_utils.PipelineException


class IterableQueue(Queue, tp.Generic[T], tp.Iterable[T]):
    def __init__(self, maxsize: int = 0, total_sources: int = 1):
        super().__init__(maxsize=maxsize, ctx=multiprocessing.get_context())

        self.namespace = utils.Namespace(
            remaining=total_sources, exception=False, force_stop=False
        )
        self.exception_queue: Queue[PipelineException] = Queue(
            ctx=multiprocessing.get_context()
        )

    def get(self, block: bool = True, timeout: tp.Optional[float] = None) -> T:
        pass

    def clear(self):
        pass

    def __iter__(self) -> tp.Iterator[T]:
        while not self.is_done():
            try:
                x = self.get(timeout=pypeln_utils.TIMEOUT)
            except Empty:
                continue

            yield x

    def is_done(self):
        pass

    def worker_done(self):
        # with self.namespace:
        #     self.namespace.remaining -= 1
        pass

    def stop(self):
        pass

    def kill(self):
        pass

    def raise_exception(self, exception: BaseException):
        pass

    def get_pipeline_exception(self, exception: BaseException) -> PipelineException:
        pass

    def __getstate__(self):
        return super().__getstate__() + (self.namespace, self.exception_queue)

    def __setstate__(self, state):
        super().__setstate__(state[:-2])
        self.namespace, self.exception_queue = state[-2:]


class OutputQueues(tp.List[IterableQueue[T]], tp.Generic[T]):
    def put(self, x: T):
        for queue in self:
            queue.put(x)

    def worker_done(self):
        pass

    def stop(self):
        pass

    def kill(self):
        pass
