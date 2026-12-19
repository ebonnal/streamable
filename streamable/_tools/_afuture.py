import asyncio
from abc import abstractmethod
from concurrent import futures
from contextlib import suppress
from typing import (
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Sized,
    TypeVar,
    Union,
)

from streamable._tools._func import suppressing

T = TypeVar("T")


class Signal(asyncio.Future):
    def __init__(self) -> None:
        super().__init__(loop=asyncio.get_running_loop())
        self.futures: List[futures.Future] = []

    def __call__(self, _: futures.Future) -> None:
        with suppress(RuntimeError):
            self.get_loop().call_soon_threadsafe(lambda: self.set_result(None))

    @classmethod
    def of(
        cls,
        future: Union[asyncio.Future, futures.Future],
    ) -> "asyncio.Future[None]":
        if asyncio.isfuture(future):
            return future
        signal = cls()
        future.add_done_callback(signal)
        signal.futures.append(future)
        return signal

    def close(self) -> None:
        while self.futures:
            fut = self.futures.pop()
            with fut._condition:
                if not fut.done():
                    fut._done_callbacks.remove(self)  # type: ignore


def cancel_threadsafe(
    fs: Union[
        asyncio.Future,
        futures.Future,
        Iterable[Union[asyncio.Future, futures.Future]],
        None,
    ],
) -> None:
    """Cancels the given futures in a thread-safe manner. If async, retrieves its exception if any."""
    if fs is None:
        return
    if isinstance(fs, (asyncio.Future, futures.Future)):
        fs = (fs,)
    else:
        fs = tuple(fs)
    for future in fs:
        if isinstance(future, futures.Future):
            future.cancel()
        elif future.done():
            if not future.cancelled():
                future.exception()
        else:
            with suppress(RuntimeError):
                future.get_loop().call_soon_threadsafe(_cancel_and_read_error, future)


def _cancel_and_read_error(future: asyncio.Future) -> None:
    future.cancel()
    future.add_done_callback(lambda f: f.cancelled() or f.exception())


async def ensure_done(
    fs: Union[
        Union[asyncio.Future, futures.Future, None],
        Iterable[Union[asyncio.Future, futures.Future]],
    ],
    timeout: "Optional[float]" = None,
    cancel: bool = False,
    return_when: str = asyncio.ALL_COMPLETED,
) -> bool:
    """Returns True if all futures completed within the timeout."""
    if fs is None:
        return True
    if isinstance(fs, (asyncio.Future, futures.Future)):
        fs = (fs,)
    else:
        fs = tuple(fs)
    if cancel:
        for fut in fs:
            fut.cancel()
    all_done = all(fut.done() for fut in fs)
    if return_when == asyncio.FIRST_COMPLETED and any(fut.done() for fut in fs):
        return all_done
    if not all_done:
        if timeout == 0:
            return False
        futures_to_wait = [Signal.of(fut) for fut in fs]
        try:
            return not (
                await asyncio.wait(
                    futures_to_wait,
                    timeout=timeout,
                    return_when=return_when,
                )
            )[1]
        finally:
            for fut in futures_to_wait:
                if isinstance(fut, Signal):
                    fut.close()
    return True


def cancelling_on_error(
    loop: asyncio.AbstractEventLoop, awaitable: "Awaitable[T]"
) -> T:
    task = asyncio.ensure_future(awaitable, loop=loop)
    try:
        return loop.run_until_complete(task)
    except BaseException:
        loop.run_until_complete(ensure_done(task, cancel=True))
        raise
    finally:
        del task


class FailedFuture(asyncio.Future):
    __slots__ = ()

    def __init__(self, exception: Exception):
        super().__init__()
        self.set_exception(exception)


class FutureResults(AsyncIterator[T], Sized):
    """
    Iterator over added futures' results. Supports adding new futures after iteration started.

    One `asyncio.Event` for all the waits: set when an added future gets done or on `.notify`.
    The waiter checks the state it waits on before `.wait_change`: in a single event loop
    nothing runs between that check and the event's clear, so no wake-up is lost.
    """

    __slots__ = ("_futures", "_cleared", "_changed")

    def __init__(self) -> None:
        self._futures: Dict["Union[asyncio.Future[T], futures.Future[T]]", object] = {}
        # flag to ensure that done callbacks do not act on futures post-clear
        self._cleared = False
        self._changed = asyncio.Event()

    @abstractmethod
    def next_is_ready(self) -> bool:
        """Whether `__anext__` would return or raise without waiting."""

    def _add_done_callback(
        self,
        future: "Union[asyncio.Future[T], futures.Future[T]]",
        done_callback: Callable[["Union[asyncio.Future[T], futures.Future[T]]"], None],
    ) -> None:
        if isinstance(future, futures.Future):
            loop = asyncio.get_running_loop()
            future.add_done_callback(
                lambda fut: suppressing(
                    RuntimeError, loop.call_soon_threadsafe, done_callback, fut
                )
            )
        else:
            future.add_done_callback(done_callback)

    def add(self, future: "Union[asyncio.Future[T], futures.Future[T]]") -> None:
        if self._cleared:
            # added by a pull that completed while stopping: it would never be awaited
            future.cancel()
            return
        self._futures[future] = None
        self._add_done_callback(future, self._done_callback)

    def _done_callback(
        self, future: "Union[asyncio.Future[T], futures.Future[T]]"
    ) -> None:
        if not self._cleared:
            self._changed.set()

    def notify(self) -> None:
        """Wakes up `.wait_change`."""
        self._changed.set()

    async def wait_change(self) -> None:
        """
        Waits for a future to get done or for a `.notify`.
        The caller checks the state it waits on right before calling.
        """
        self._changed.clear()
        await self._changed.wait()

    def __len__(self) -> int:
        return len(self._futures)

    def cancel(self) -> None:
        for future in self._futures:
            future.cancel()

    def cancel_threadsafe(self) -> None:
        cancel_threadsafe(self._futures)

    async def gather(self) -> None:
        await ensure_done(self._futures)

    def clear(self) -> None:
        self._futures.clear()
        self._cleared = True


class FIFOFutureResults(FutureResults[T]):
    """
    First In First Out
    """

    __slots__ = ()

    def _oldest(self) -> "Union[asyncio.Future[T], futures.Future[T]]":
        return next(iter(self._futures))

    def next_is_ready(self) -> bool:
        return len(self._futures) > 0 and self._oldest().done()

    async def __anext__(self) -> T:
        future = self._oldest()
        await ensure_done(future)
        try:
            return future.result()
        finally:
            self._futures.pop(future, None)
            del future


class FDFOFutureResults(FutureResults[T]):
    """
    First Done First Out
    """

    __slots__ = ("_done_futures",)

    def __init__(self) -> None:
        super().__init__()
        self._done_futures: "asyncio.Queue[Union[asyncio.Future[T], futures.Future[T]]]" = asyncio.Queue()

    def next_is_ready(self) -> bool:
        # the queue, not `any(fut.done() ...)`: `__anext__` reads the queue, which a done
        # future enters only once its done callback ran
        return not self._done_futures.empty()

    def clear(self) -> None:
        super().clear()
        while not self._done_futures.empty():
            self._done_futures.get_nowait()

    def _done_callback(
        self, future: "Union[asyncio.Future[T], futures.Future[T]]"
    ) -> None:
        if not self._cleared:
            self._done_futures.put_nowait(future)
        super()._done_callback(future)

    async def __anext__(self) -> T:
        done_future = await self._done_futures.get()
        try:
            return done_future.result()
        finally:
            self._futures.pop(done_future, None)
            del done_future
