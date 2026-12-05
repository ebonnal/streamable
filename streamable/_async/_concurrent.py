import asyncio
import datetime
import time
import weakref
from abc import abstractmethod
from collections import defaultdict, deque
from concurrent import futures
from concurrent.futures import Executor, ThreadPoolExecutor
from contextlib import suppress
from typing import (
    AsyncIterable,
    AsyncIterator,
    Callable,
    Deque,
    Dict,
    Generic,
    Iterable,
    List,
    Optional,
    Tuple,
    Union,
    cast,
)

from streamable._async._base import (
    T,
    U,
    _BaseObserveAsyncIterator,
    _BaseOperationAsyncIterator,
)
from streamable._tools._afuture import (
    FailedFuture,
    FDFOFutureResults,
    FIFOFutureResults,
    FutureResults,
    cancel_threadsafe,
    ensure_done,
)
from streamable._tools._async import (
    AsyncCallable,
    anext,
    semaphored,
)
from streamable._tools._error import ExceptionContainer
from streamable._tools._iter import (
    ClosableAsyncIterator,
    GuardedAsyncIterator,
    GuardedIterator,
)
from streamable._tools._observation import Observation
from streamable._tools._sentinel import STOP_ITERATION
from streamable._tools._validation import validate_iterable


class _Puller(Generic[T]):
    __slots__ = (
        "upstream",
        "elems",
        "event",
        "_semaphore",
        "_pulling_task",
        "_stopper_task",
        "_stopped",
    )

    def __init__(
        self,
        upstream: AsyncIterator[T],
        ahead_pulls: int,
    ) -> None:
        self.upstream = upstream
        self.elems: "asyncio.Queue[Union[T, ExceptionContainer]]" = asyncio.Queue()
        self.event = asyncio.Event()
        self._semaphore = asyncio.Semaphore(ahead_pulls)
        self._stopped = False
        self._stopper_task = asyncio.create_task(self._stopper())
        self._pulling_task = asyncio.create_task(self._pulling())

    def allow_to_pull(self) -> None:
        self._semaphore.release()

    async def _ask_to_pull(self) -> None:
        await self._semaphore.acquire()

    async def _stopper(self) -> None:
        try:
            await asyncio.sleep(float("inf"))
        except asyncio.CancelledError:
            self._stopped = True
            self.allow_to_pull()
            await ensure_done(self._pulling_task, cancel=True)

    async def _pulling(self) -> None:
        try:
            await self._ask_to_pull()
            while not self._stopped:
                try:
                    self.elems.put_nowait(await self.upstream.__anext__())
                    self.event.set()
                except StopAsyncIteration:
                    self.stop()
                    self.elems.put_nowait(STOP_ITERATION)
                    self.event.set()
                    continue
                except BaseException as e:
                    if not self._stopped:
                        self.elems.put_nowait(ExceptionContainer(e))
                        self.event.set()
                await self._ask_to_pull()
        except asyncio.CancelledError:
            # gentle exit to avoid ref cycle, safe to not propagate
            # the cancellation because this task is never awaited
            pass

    def stop(self, threadsafe: bool = False) -> None:
        if not self._stopped:
            self._stopped = True
            if threadsafe:
                with suppress(RuntimeError):
                    self._stopper_task.get_loop().call_soon_threadsafe(
                        self._stopper_task.cancel
                    )
            else:
                self._stopper_task.cancel()

    async def wait(self) -> None:
        await ensure_done(
            (
                self._stopper_task,
                self._pulling_task,
            )
        )

    def clear(self) -> None:
        while not self.elems.empty():
            self.elems.get_nowait()


class _PullerBasedAsyncIterator(_BaseOperationAsyncIterator[T, U]):
    __slots__ = ("_ahead_pulls", "_stopped", "_puller")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        ahead_pulls: int,
    ) -> None:
        super().__init__(upstream)
        self._ahead_pulls = ahead_pulls
        self._puller: Optional[_Puller] = None
        self._stopped = False

    @property
    def lazy_puller(self) -> _Puller[T]:
        if self._puller is None:
            self._puller = _Puller(
                self.upstream,
                self._ahead_pulls,
            )
        return self._puller

    async def _terminate(self) -> None:
        self._stopped = True
        if self._puller:
            self._puller.stop()
            await self._puller.wait()
            self._puller.clear()
            self._puller.elems.put_nowait(STOP_ITERATION)

    async def aclose(self) -> None:
        if not self._closed:
            await self._terminate()
            await self._safe_aclose_upstream()
            self._closed = True

    def __del__(self) -> None:
        if self._puller:
            self._puller.stop(threadsafe=True)
            self._puller.clear()


##########
# buffer #
##########


class BufferAsyncIterator(_PullerBasedAsyncIterator[T, T]):
    __slots__ = ()

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        up_to: int,
    ) -> None:
        super().__init__(upstream, up_to)

    def next_is_ready(self) -> bool:
        return self._stopped or self.lazy_puller.elems.qsize() > 0

    async def __anext__(self) -> T:
        if self._stopped:
            raise StopAsyncIteration
        # a cancelled `.get` takes no element: release only once one is taken
        elem = await self.lazy_puller.elems.get()
        self.lazy_puller.allow_to_pull()
        if elem is STOP_ITERATION:
            await self._terminate()
            raise StopAsyncIteration
        try:
            return ExceptionContainer.raise_if_instance(elem)
        finally:
            del elem


#########
# catch #
#########


class GroupByWithinAsyncIterator(_PullerBasedAsyncIterator[T, Tuple[U, List[T]]]):
    __slots__ = (
        "up_to",
        "by",
        "within_seconds",
        "_groups",
        "_to_raise",
        "_in_flight_pull",
    )

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        up_to: Optional[int],
        by: AsyncCallable[T, U],
        within: datetime.timedelta,
    ) -> None:
        super().__init__(upstream, 0)
        self.up_to = up_to or cast(int, float("inf"))
        self.by = by
        self.within_seconds = within.total_seconds()
        self._groups: Dict[U, Tuple[float, List[T]]] = defaultdict(
            lambda: (time.perf_counter(), [])
        )
        self._to_raise: Optional[Exception] = None
        self._in_flight_pull: "Optional[asyncio.Task[Union[T, ExceptionContainer]]]" = (
            None
        )

    @staticmethod
    def _oldest_group(groups: Dict[U, Tuple[float, List[T]]]) -> Tuple[U, List[T]]:
        oldest_key = next(iter(groups.keys()))
        return (oldest_key, groups.pop(oldest_key)[1])

    def _timeout(self, groups: Dict[U, Tuple[float, List[T]]]) -> Optional[float]:
        if groups:
            oldest_group_time = next(iter(groups.values()))[0]
            timeout = oldest_group_time + self.within_seconds - time.perf_counter()
            return max(0, timeout)
        return None

    async def __anext__(self) -> Tuple[U, List[T]]:
        if self._to_raise is not None:
            if self._groups:
                return self._oldest_group(self._groups)
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        if self._stopped:
            raise StopAsyncIteration
        while True:
            try:
                if self._in_flight_pull is None:
                    self.lazy_puller.allow_to_pull()
                    self._in_flight_pull = asyncio.create_task(
                        self.lazy_puller.elems.get()
                    )
                timeout = self._timeout(self._groups)
                if not await ensure_done(self._in_flight_pull, timeout=timeout):
                    return self._oldest_group(self._groups)
                try:
                    elem = ExceptionContainer.raise_if_instance(
                        self._in_flight_pull.result()
                    )
                finally:
                    self._in_flight_pull = None
                if elem is STOP_ITERATION:
                    self._to_raise = StopAsyncIteration()
                    await self._terminate()
                    return await self.__anext__()
                key = await self.by(elem)
                _, group = self._groups[key]
                group.append(elem)
                if len(group) == self.up_to:
                    del self._groups[key]
                    return (key, group)
            except Exception as e:
                if self._groups:
                    self._to_raise = e
                    return await self.__anext__()
                raise

    async def _terminate(self) -> None:
        await ensure_done(self._in_flight_pull, cancel=True)
        self._in_flight_pull = None
        await super()._terminate()

    def __del__(self) -> None:
        super().__del__()
        cancel_threadsafe(self._in_flight_pull)


########
# skip #
########


class EveryIntervalObserveAsyncIterator(_BaseObserveAsyncIterator[T]):
    __slots__ = ("__weakref__", "every", "_task")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        subject: str,
        every: datetime.timedelta,
        do: AsyncCallable[Observation, object],
    ) -> None:
        super().__init__(upstream, subject, do)
        self.every = every
        self._task: Optional["asyncio.Task[None]"] = None

    @staticmethod
    async def _observer(
        weak_self: "weakref.ReferenceType[EveryIntervalObserveAsyncIterator[T]]",
        every_seconds: float,
        stopped: asyncio.Event,
    ) -> None:
        self = weak_self()
        wait_stop = asyncio.create_task(stopped.wait())
        try:
            while self and not stopped.is_set():
                await self._observe()
                self = None
                await ensure_done(wait_stop, timeout=every_seconds)
                self = weak_self()
        finally:
            stopped.set()

    async def _activate(self) -> None:
        await super()._activate()
        if self._closed:
            self._stopped.set()
            return
        self._task = asyncio.create_task(
            self._observer(
                weakref.ref(self),
                self.every.total_seconds(),
                self._stopped,
            )
        )
        await asyncio.sleep(0)

    def _threshold(self, observed: int) -> int:
        return cast(int, float("inf"))

    async def _terminate(self) -> None:
        self._stopped.set()
        await ensure_done(self._task)
        await super()._terminate()

    def __del__(self) -> None:
        if self._task is not None:
            with suppress(RuntimeError):
                self._task.get_loop().call_soon_threadsafe(self._stopped.set)


############
# throttle #
############


class _ConcurrentAsyncIterator(_BaseOperationAsyncIterator[T, U]):
    __slots__ = (
        "concurrency",
        "_executor",
        "_stopped",
        "_executor_owned",
    )

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        concurrency: Union[int, Executor],
    ) -> None:
        super().__init__(upstream)

        self.concurrency: int
        self._executor: Optional[Executor] = None
        self._stopped: bool = False
        self._executor_owned: bool
        if isinstance(concurrency, int):
            self._executor_owned = True
            self.concurrency = concurrency
        else:
            self._executor = concurrency
            self._executor_owned = False
            self.concurrency = getattr(self._executor, "_max_workers")

    @property
    def _lazy_executor(self) -> Executor:
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=self.concurrency)
        return self._executor

    def _safe_shutdown_executor(self, wait: bool = True) -> None:
        if self._executor and self._executor_owned:
            self._executor.shutdown(wait=wait)

    @abstractmethod
    async def _terminate(self) -> None: ...

    @abstractmethod
    def _cancel_threadsafe(self) -> None: ...

    async def aclose(self) -> None:
        if not self._closed:
            await self._terminate()
            await self._safe_aclose_upstream()
            self._closed = True

    def __del__(self) -> None:
        self._cancel_threadsafe()
        self._safe_shutdown_executor(wait=False)


class _ConcurrentMapAsyncIterator(_ConcurrentAsyncIterator[T, U]):
    __slots__ = ("as_completed", "_future_results")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        concurrency: Union[int, Executor],
        as_completed: bool,
    ) -> None:
        self.as_completed = as_completed
        self._future_results: Optional[FutureResults[U]] = None
        super().__init__(upstream, concurrency)

    @property
    def _lazy_future_results(self) -> FutureResults[U]:
        if self._future_results is None:
            self._future_results = (
                FDFOFutureResults if self.as_completed else FIFOFutureResults
            )(
                self.upstream.lazy_puller.event
                if isinstance(self.upstream, BufferAsyncIterator)
                else None
            )
        return self._future_results

    @abstractmethod
    def _launch_task(
        self, elem: T
    ) -> "Union[asyncio.Future[U], futures.Future[U]]": ...

    async def _next_future(
        self,
    ) -> "Optional[Union[asyncio.Future[U], futures.Future[U]]]":
        try:
            elem = await self.upstream.__anext__()
        except StopAsyncIteration:
            return None
        except Exception as e:
            return FailedFuture(e)
        return self._launch_task(elem)

    def _upstream_buffer_or_result_ready(self) -> bool:
        return (
            self._upstream_buffer_ready() or self._lazy_future_results.next_is_ready()
        )

    def _upstream_buffer_ready(self) -> bool:
        return cast(BufferAsyncIterator, self.upstream).next_is_ready()

    async def __anext__(self) -> U:
        if self._stopped:
            raise StopAsyncIteration
        future_results = self._lazy_future_results
        while len(future_results) < self.concurrency + 1:
            if future_results.event is not None:
                while True:
                    future_results.event.clear()
                    if self._upstream_buffer_or_result_ready():
                        break
                    await future_results.event.wait()
                if not self._upstream_buffer_ready():
                    break
            future = await self._next_future()
            if future is None:
                # no more tasks to queue
                break
            future_results.add(future)
            del future
        if not future_results:
            await self._terminate()
            return await self.__anext__()
        return await future_results.__anext__()

    async def _terminate(self) -> None:
        self._stopped = True
        if self._future_results:
            self._future_results.cancel()
            await self._future_results.gather()
            self._future_results.clear()
        self._safe_shutdown_executor()

    def _cancel_threadsafe(self) -> None:
        if self._future_results:
            self._future_results.cancel_threadsafe()
            self._future_results.clear()


class AsyncConcurrentMapAsyncIterator(_ConcurrentMapAsyncIterator[T, U]):
    __slots__ = ("into", "_semaphore")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        into: AsyncCallable[T, U],
        concurrency: Union[int, Executor],
        as_completed: bool,
    ) -> None:
        self.into = into
        self._semaphore: Optional[asyncio.Semaphore] = None
        super().__init__(upstream, concurrency, as_completed)

    @property
    def _lazy_semaphore(self) -> asyncio.Semaphore:
        if self._semaphore is None:
            self._semaphore = asyncio.Semaphore(self.concurrency)
        return self._semaphore

    def _launch_task(self, elem: T) -> "asyncio.Future[U]":
        return asyncio.create_task(semaphored(self.into, elem, self._lazy_semaphore))


class ExecutorConcurrentMapAsyncIterator(_ConcurrentMapAsyncIterator[T, U]):
    __slots__ = ("into",)

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        into: Callable[[T], U],
        concurrency: Union[int, Executor],
        as_completed: bool,
    ) -> None:
        self.into = into
        super().__init__(upstream, concurrency, as_completed)

    def _launch_task(self, elem: T) -> "futures.Future[U]":
        return self._lazy_executor.submit(self.into, elem)


class ConcurrentFlattenAsyncIterator(
    _ConcurrentAsyncIterator[Union[Iterable[T], AsyncIterable[T]], T]
):
    __slots__ = (
        "as_completed",
        "_iterators_and_futures",
    )

    def __init__(
        self,
        upstream: ClosableAsyncIterator[Union[Iterable[T], AsyncIterable[T]]],
        concurrency: Union[int, ThreadPoolExecutor],
        as_completed: bool = False,
    ) -> None:
        self.as_completed = as_completed
        self._iterators_and_futures: Deque[
            Tuple[
                Union[GuardedAsyncIterator[T], GuardedIterator[T], None],
                "Union[asyncio.Future[T], futures.Future[T]]",
            ]
        ] = deque()
        super().__init__(upstream, concurrency)

    def _launch_task_from_iter(
        self, iterator: Union[GuardedAsyncIterator[T], GuardedIterator[T]]
    ) -> "Union[asyncio.Future[T], futures.Future[T]]":
        if isinstance(iterator, GuardedAsyncIterator):
            return asyncio.create_task(anext(iterator, STOP_ITERATION))
        return self._lazy_executor.submit(next, iterator, STOP_ITERATION)

    async def _launch_task_from_next_iter(
        self,
    ) -> Optional[
        Tuple[
            Union[GuardedAsyncIterator[T], GuardedIterator[T], None],
            "Union[asyncio.Future[T], futures.Future[T]]",
        ]
    ]:
        try:
            iterable = await self.upstream.__anext__()
            validate_iterable(iterable)
            iterator: Union[GuardedAsyncIterator[T], GuardedIterator[T]] = (
                GuardedAsyncIterator(iterable)
                if isinstance(iterable, AsyncIterable)
                else GuardedIterator(iterable)
            )
        except StopAsyncIteration:
            return None
        except Exception as e:
            return (None, FailedFuture(e))
        return (iterator, self._launch_task_from_iter(iterator))

    async def __anext__(self) -> T:
        while True:
            if self._stopped:
                raise StopAsyncIteration
            while len(self._iterators_and_futures) < self.concurrency:
                iterator_and_future = await self._launch_task_from_next_iter()
                if iterator_and_future is None:
                    # no more tasks to queue
                    break
                self._iterators_and_futures.append(iterator_and_future)
                del iterator_and_future
            if not self._iterators_and_futures:
                await self._terminate()
                continue
            if self.as_completed:
                await ensure_done(
                    (fut for _, fut in self._iterators_and_futures),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                iterator, future = next(
                    (it, fut) for it, fut in self._iterators_and_futures if fut.done()
                )
                self._iterators_and_futures.remove((iterator, future))
            else:
                iterator, future = self._iterators_and_futures[0]
                await ensure_done(future)
                self._iterators_and_futures.popleft()
            try:
                elem = future.result()
                if elem is STOP_ITERATION:
                    iterator = None
                    continue
                return elem
            finally:
                del future
                if iterator is not None:
                    self._iterators_and_futures.append(
                        (iterator, self._launch_task_from_iter(iterator))
                    )

    async def _terminate(self) -> None:
        self._stopped = True
        await ensure_done((fut for _, fut in self._iterators_and_futures), cancel=True)
        for iterator, _ in self._iterators_and_futures:
            if isinstance(iterator, GuardedAsyncIterator):
                await iterator.aclose()
            elif iterator is not None:
                if self._executor is None or getattr(self._executor, "_shutdown", True):
                    iterator.close()
                else:
                    await asyncio.wrap_future(
                        self._lazy_executor.submit(iterator.close)
                    )
        self._iterators_and_futures.clear()
        self._safe_shutdown_executor()

    def _cancel_threadsafe(self) -> None:
        cancel_threadsafe(future for _, future in self._iterators_and_futures)
