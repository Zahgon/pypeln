import asyncio
import threading
import time
import typing as tp
from dataclasses import dataclass

from pypeln import utils as pypeln_utils

from .queue import IterableQueue
from .worker import Worker


@dataclass
class Supervisor:
    workers: tp.List[Worker]
    main_queue: IterableQueue
    done: bool = False

    async def stop(self):
        pass

    def stop_nowait(self):
        pass

    def start(self):
        for worker in self.workers:
            worker.start()

    def __enter__(self):
        self.start()

    def __exit__(self, *args):
        self.stop_nowait()

    async def __aenter__(self):
        self.start()

    async def __aexit__(self, *args):
        await self.stop()
