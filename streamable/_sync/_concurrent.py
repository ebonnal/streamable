import datetime
import queue
import time
import weakref
from abc import abstractmethod
from collections import defaultdict, deque
from concurrent import futures
from concurrent.futures import Executor, Future, ThreadPoolExecutor
from contextlib import suppress
from threading import Event, Semaphore, Thread
from typing import (
    AsyncIterable,
    Callable,
    Deque,
    Dict,
    Generic,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
    cast,
)

from streamable._sync._base import (
    T,
    U,
    _BaseObserveIterator,
    _BaseOperationIterator,
)
from streamable._tools._error import ExceptionContainer
from streamable._tools._future import (
    FailedFuture,
    FDFOFutureResults,
    FIFOFutureResults,
    FutureResults,
    ensure_done,
)
from streamable._tools._iter import (
    AsyncToSyncIterator,
    ClosableIterator,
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
        "_pulling_thread",
        "_stopped",
    )

    def __init__(
        self,
        upstream: Iterator[T],
        ahead_pulls: int,
    ) -> None:
        self.upstream = upstream
        self.elems: "queue.Queue[Union[T, ExceptionContainer]]" = queue.Queue()
        self.event = Event()
        self._semaphore = Semaphore(ahead_pulls)
        self._stopped: bool = False
        self._pulling_thread = Thread(target=self._pulling, daemon=True)

    @property
    def started(self) -> bool:
        return self._pulling_thread.ident is not None

    def start(self) -> None:
        self._pulling_thread.start()

    def allow_to_pull(self) -> None:
        self._semaphore.release()

    def _ask_to_pull(self) -> None:
        self._semaphore.acquire()

    def _pulling(self) -> None:
        self._ask_to_pull()
        while not self._stopped:
            try:
                self.elems.put_nowait(self.upstream.__next__())
                self.event.set()
            except StopIteration:
                self.elems.put_nowait(STOP_ITERATION)
                self.event.set()
                break
            except BaseException as e:
                if not self._stopped:
                    self.elems.put_nowait(ExceptionContainer(e))
                    self.event.set()
            self._ask_to_pull()

    def stop(self) -> None:
        self._stopped = True
        self.allow_to_pull()

    def wait(self) -> None:
        with suppress(RuntimeError):
            self._pulling_thread.join()

    def clear(self) -> None:
        with self.elems.mutex:
            self.elems.queue.clear()


class _PullerBasedIterator(_BaseOperationIterator[T, U]):
    __slots__ = ("_ahead_pulls", "_stopped", "_puller")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        ahead_pulls: int,
    ) -> None:
        super().__init__(upstream)
        self._ahead_pulls = ahead_pulls
        self._puller: Optional[_Puller[T]] = None
        self._stopped = False

    @property
    def lazy_puller(self) -> _Puller[T]:
        if self._puller is None:
            self._puller = _Puller(self.upstream, self._ahead_pulls)
        if not self._puller.started:
            self._puller.start()
        return self._puller

    def _terminate(self) -> None:
        self._stopped = True
        if self._puller:
            self._puller.stop()
            self._puller.wait()
            self._puller.clear()
            self._puller.elems.put_nowait(STOP_ITERATION)

    def close(self) -> None:
        if not self._closed:
            self._terminate()
            self._safe_close_upstream()
            self._closed = True

    def __del__(self) -> None:
        if self._puller:
            self._puller.stop()
            self._puller.clear()


##########
# buffer #
##########


class BufferIterator(_PullerBasedIterator[T, T]):
    __slots__ = ()

    def __init__(
        self,
        upstream: ClosableIterator[T],
        up_to: int,
    ) -> None:
        super().__init__(upstream, up_to)

    def next_is_ready(self) -> bool:
        return self._stopped or self.lazy_puller.elems.qsize() > 0

    def __next__(self) -> T:
        if self._stopped:
            raise StopIteration
        puller = self.lazy_puller
        try:
            elem = puller.elems.get()
        finally:
            # always allow next pull, avoiding hang on next `__next__`
            # if interrupted `.get` dropped the pending element
            puller.allow_to_pull()
        if elem is STOP_ITERATION:
            self._terminate()
            raise StopIteration
        try:
            return ExceptionContainer.raise_if_instance(elem)
        finally:
            del elem


#########
# catch #
#########


class GroupByWithinIterator(_PullerBasedIterator[T, Tuple[U, List[T]]]):
    __slots__ = (
        "up_to",
        "by",
        "within_seconds",
        "_groups",
        "_to_raise",
        "_should_allow_to_pull",
    )

    def __init__(
        self,
        upstream: ClosableIterator[T],
        up_to: Optional[int],
        by: Callable[[T], U],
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
        self._should_allow_to_pull: bool = True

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

    def __next__(self) -> Tuple[U, List[T]]:
        if self._to_raise is not None:
            if self._groups:
                return self._oldest_group(self._groups)
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        if self._stopped:
            raise StopIteration
        puller = self.lazy_puller
        while True:
            try:
                if self._should_allow_to_pull:
                    puller.allow_to_pull()
                    self._should_allow_to_pull = False
                try:
                    elem = puller.elems.get(timeout=self._timeout(self._groups))
                    self._should_allow_to_pull = True
                except queue.Empty:
                    return self._oldest_group(self._groups)
                try:
                    elem = ExceptionContainer.raise_if_instance(elem)
                except BaseException:
                    del elem
                    raise
                if elem is STOP_ITERATION:
                    self._to_raise = StopIteration()
                    self._terminate()
                    return self.__next__()
                key = self.by(elem)
                _, group = self._groups[key]
                group.append(elem)
                if len(group) == self.up_to:
                    del self._groups[key]
                    return (key, group)
            except Exception as e:
                if self._groups:
                    self._to_raise = e
                    return self.__next__()
                raise


########
# skip #
########


class EveryIntervalObserveIterator(_BaseObserveIterator[T]):
    __slots__ = ("__weakref__", "every", "_thread_is_done")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        subject: str,
        every: datetime.timedelta,
        do: Callable[[Observation], object],
    ) -> None:
        super().__init__(upstream, subject, do)
        self.every = every
        self._thread_is_done = Event()

    @staticmethod
    def _observer(
        weak_self: "weakref.ReferenceType[EveryIntervalObserveIterator[T]]",
        every_seconds: float,
        stopped: Event,
        thread_is_done: Event,
    ) -> None:
        self = weak_self()
        while self and not stopped.is_set():
            self._observe()
            self = None
            stopped.wait(timeout=every_seconds)
            self = weak_self()
        thread_is_done.set()

    def _activate(self) -> None:
        if self._closed:
            self._stopped.set()
            self._thread_is_done.set()
            return
        Thread(
            target=self._observer,
            args=(
                weakref.ref(self),
                self.every.total_seconds(),
                self._stopped,
                self._thread_is_done,
            ),
            daemon=True,
        ).start()
        super()._activate()

    def _threshold(self, observed: int) -> int:
        return cast(int, float("inf"))

    def _terminate(self) -> None:
        self._stopped.set()
        self._thread_is_done.wait()
        super()._terminate()

    def __del__(self) -> None:
        self._stopped.set()


############
# throttle #
############


class _ConcurrentIterator(_BaseOperationIterator[T, U]):
    __slots__ = (
        "concurrency",
        "_executor",
        "_stopped",
        "_executor_owned",
    )

    def __init__(
        self,
        upstream: ClosableIterator[T],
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
    def _terminate(self) -> None: ...

    @abstractmethod
    def _cancel(self) -> None: ...

    def close(self) -> None:
        if not self._closed:
            self._terminate()
            self._safe_close_upstream()
            self._closed = True

    def __del__(self) -> None:
        self._cancel()
        self._safe_shutdown_executor(wait=False)


class ConcurrentMapIterator(_ConcurrentIterator[T, U]):
    __slots__ = ("into", "as_completed", "_future_results")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        into: Callable[[T], U],
        concurrency: Union[int, Executor],
        as_completed: bool,
    ) -> None:
        self.into = into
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
                if isinstance(self.upstream, BufferIterator)
                else None
            )
        return self._future_results

    def _next_future(self) -> Optional["Future[U]"]:
        try:
            elem = self.upstream.__next__()
        except StopIteration:
            return None
        except Exception as e:
            return FailedFuture(e)
        return self._lazy_executor.submit(self.into, elem)

    def _upstream_buffer_or_result_ready(self) -> bool:
        return (
            self._upstream_buffer_ready() or self._lazy_future_results.next_is_ready()
        )

    def _upstream_buffer_ready(self) -> bool:
        return cast(BufferIterator, self.upstream).next_is_ready()

    def __next__(self) -> U:
        if self._stopped:
            raise StopIteration
        future_results = self._lazy_future_results
        while len(future_results) < self.concurrency + 1:
            if future_results.event is not None:
                while True:
                    future_results.event.clear()
                    if self._upstream_buffer_or_result_ready():
                        break
                    future_results.event.wait()
                if not self._upstream_buffer_ready():
                    break
            future = self._next_future()
            if future is None:
                # no more tasks to queue
                break
            future_results.add(future)
            del future
        if not future_results:
            self._terminate()
            return self.__next__()
        return future_results.__next__()

    def _terminate(self) -> None:
        self._stopped = True
        if self._future_results:
            self._future_results.cancel()
            self._future_results.gather()
            self._future_results.clear()
        self._safe_shutdown_executor()

    def _cancel(self) -> None:
        if self._future_results:
            self._future_results.cancel()
            self._future_results.clear()


class ConcurrentFlattenIterator(
    _ConcurrentIterator[Union[Iterable[T], AsyncIterable[T]], T]
):
    __slots__ = (
        "as_completed",
        "_iterators_and_futures",
    )

    def __init__(
        self,
        upstream: ClosableIterator[Union[Iterable[T], AsyncIterable[T]]],
        concurrency: Union[int, ThreadPoolExecutor],
        as_completed: bool = False,
    ) -> None:
        self.as_completed = as_completed
        self._iterators_and_futures: Deque[
            Tuple[Optional[ClosableIterator[T]], "Future[T]"]
        ] = deque()
        super().__init__(upstream, concurrency)

    def _launch_task_from_iter(self, iterator: ClosableIterator[T]) -> "Future[T]":
        return self._lazy_executor.submit(next, iterator, STOP_ITERATION)

    def _launch_task_from_next_iter(
        self,
    ) -> Optional[Tuple[Optional[ClosableIterator[T]], "Future[T]"]]:
        try:
            iterable = self.upstream.__next__()
            validate_iterable(iterable)
            iterator: ClosableIterator[T] = (
                GuardedIterator(iterable)
                if isinstance(iterable, Iterable)
                else AsyncToSyncIterator(GuardedAsyncIterator(iterable))
            )
        except StopIteration:
            return None
        except Exception as e:
            return (None, FailedFuture(e))
        return (iterator, self._launch_task_from_iter(iterator))

    def __next__(self) -> T:
        while True:
            if self._stopped:
                raise StopIteration
            while len(self._iterators_and_futures) < self.concurrency:
                iterator_and_future = self._launch_task_from_next_iter()
                if iterator_and_future is None:
                    # no more tasks to queue
                    break
                self._iterators_and_futures.append(iterator_and_future)
                del iterator_and_future
            if not self._iterators_and_futures:
                self._terminate()
                continue
            if self.as_completed:
                ensure_done(
                    (fut for _, fut in self._iterators_and_futures),
                    return_when=futures.FIRST_COMPLETED,
                )
                iterator, future = next(
                    (it, fut) for it, fut in self._iterators_and_futures if fut.done()
                )
                self._iterators_and_futures.remove((iterator, future))
            else:
                iterator, future = self._iterators_and_futures[0]
                ensure_done(future)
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

    def _terminate(self) -> None:
        self._stopped = True
        ensure_done((future for _, future in self._iterators_and_futures), cancel=True)
        for iterator, _ in self._iterators_and_futures:
            if iterator is not None:
                iterator.close()
        self._iterators_and_futures.clear()
        self._safe_shutdown_executor()

    def _cancel(self) -> None:
        for _, future in self._iterators_and_futures:
            future.cancel()
