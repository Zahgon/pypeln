import sys
import traceback
import typing as tp
from queue import Empty, Full, Queue

from pypeln import utils as pypeln_utils

from . import utils

T = tp.TypeVar("T")


PipelineException = utils.pypeln_utils.PipelineException


class IterableQueue(Queue, tp.Generic[T], tp.Iterable[T]):
    def __init__(self, maxsize: int = 0, total_sources: int = 1):
        super().__init__(maxsize=maxsize)

        self.namespace = utils.Namespace(
            remaining=total_sources, exception=False, force_stop=False
        )
        self.exception_queue: "Queue[PipelineException]" = Queue()

    def get(self, block: bool = True, timeout: tp.Optional[float] = None) -> T:
        pass

    # put is implemented like this for thread but not for process
    # because processes can be stopped easily were as
    # threads have to be active when being terminated, implementing
    # put in this way ensures the thread constantly active.
    def put(self, x: T, block: bool = True, timeout: tp.Optional[float] = None):
        if block and timeout is None:
            while True:
                try:
                    super().put(x, block=True, timeout=pypeln_utils.TIMEOUT)
                    return
                except Full as e:
                    pass
        else:
            return super().put(x, block=False, timeout=timeout)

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
        pass
        # with self.namespace:
        #     self.namespace.remaining -= 1

    def stop(self):
        pass

    def kill(self):
        pass

    def raise_exception(self, exception: BaseException):
        pass

    def get_pipeline_exception(self, exception: BaseException) -> PipelineException:
        pass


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
