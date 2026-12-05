import datetime
import time
from collections import defaultdict, deque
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
    Type,
    Union,
    cast,
)

from streamable._sync._base import (
    Exc,
    T,
    U,
    _BaseObserveIterator,
    _BaseOperationIterator,
)
from streamable._tools._iter import (
    AsyncToSyncIterator,
    ClosableIterator,
    GuardedIterator,
    empty_iter,
    safe_close_fn,
)
from streamable._tools._observation import Observation
from streamable._tools._validation import validate_iterable


class CatchIterator(_BaseOperationIterator[T, Union[T, U]]):
    __slots__ = ("errors", "where", "replace", "do", "stop", "_stopped")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        errors: Union[Type[Exc], Tuple[Type[Exc], ...]],
        where: Optional[Callable[[Exc], object]],
        replace: Optional[Callable[[Exc], U]],
        do: Optional[Callable[[Exc], object]],
        stop: bool,
    ) -> None:
        super().__init__(upstream)
        self.errors = errors
        self.where = where
        self.replace = replace
        self.do = do
        self.stop = stop
        self._stopped = False

    def __next__(self) -> Union[T, U]:
        while True:
            if self._stopped:
                self._attempt_close_and_stop()
            try:
                return self.upstream.__next__()
            except StopIteration:
                raise
            except self.errors as e:
                if self.where is None or self.where(e):
                    if self.stop:
                        self._stopped = True
                    if self.do is not None:
                        self.do(e)
                    if self.replace is not None:
                        return self.replace(e)
                    continue
                raise


###########
# flatten #
###########


class FlattenIterator(_BaseOperationIterator[Union[Iterable[T], AsyncIterable[T]], T]):
    __slots__ = ("_iterator", "_iterator_owned")

    def __init__(
        self,
        upstream: ClosableIterator[Union[Iterable[T], AsyncIterable[T]]],
    ) -> None:
        super().__init__(upstream)
        self._iterator: Iterator[T] = empty_iter
        self._iterator_owned: bool = False

    def __next__(self) -> T:
        while True:
            try:
                return self._iterator.__next__()
            except StopIteration:
                self._iterator = empty_iter
                iterable = self.upstream.__next__()
                validate_iterable(iterable)
                if hasattr(type(iterable), "__iter__"):
                    self._iterator_owned = not hasattr(type(iterable), "__next__")
                    self._iterator = iterable.__iter__()  # type: ignore
                else:
                    self._iterator_owned = True
                    iterator = cast(AsyncIterable[T], iterable).__aiter__()
                    self._iterator = AsyncToSyncIterator(
                        iterator, owned=not hasattr(type(iterable), "__anext__")
                    )

    def close(self) -> None:
        if not self._closed:
            if self._iterator_owned:
                safe_close_fn(self._iterator)()
            self._safe_close_upstream()
            self._closed = True


#########
# group #
#########


class GroupIterator(_BaseOperationIterator[T, List[T]]):
    __slots__ = ("up_to", "_group", "_to_raise")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        up_to: Optional[int],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or cast(int, float("inf"))
        self._group: List[T] = []
        self._to_raise: Optional[Exception] = None

    def __next__(self) -> List[T]:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        while len(self._group) < self.up_to:
            try:
                self._group.append(self.upstream.__next__())
            except Exception as e:
                if self._group:
                    self._to_raise = e
                    break
                raise
        try:
            return self._group
        finally:
            self._group = []


class GroupByIterator(_BaseOperationIterator[T, Iterable[Tuple[U, List[T]]]]):
    __slots__ = ("up_to", "by", "_groups", "_to_raise")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        up_to: Optional[int],
        by: Callable[[T], U],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or cast(int, float("inf"))
        self.by = by
        self._groups: Dict[U, List[T]] = defaultdict(list)
        self._to_raise: Optional[Exception] = None

    def __next__(self) -> Iterable[Tuple[U, List[T]]]:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        while True:
            try:
                elem = self.upstream.__next__()
                key = self.by(elem)
                group = self._groups[key]
                group.append(elem)
                if len(group) == self.up_to:
                    del self._groups[key]
                    return ((key, group),)
            except Exception as e:
                if self._groups:
                    self._to_raise = e
                    try:
                        return self._groups.items()
                    finally:
                        self._groups = defaultdict(list)
                raise


class CountSkipIterator(_BaseOperationIterator[T, T]):
    __slots__ = ("_remaining_to_skip",)

    def __init__(self, upstream: ClosableIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_skip = count

    def __next__(self) -> T:
        while self._remaining_to_skip > 0:
            self.upstream.__next__()
            # do not count exceptions as skipped elements
            self._remaining_to_skip -= 1
        return self.upstream.__next__()


class PredicateSkipIterator(_BaseOperationIterator[T, T]):
    __slots__ = ("until", "_satisfied")

    def __init__(
        self, upstream: ClosableIterator[T], until: Callable[[T], object]
    ) -> None:
        super().__init__(upstream)
        self.until = until
        self._satisfied = False

    def __next__(self) -> T:
        elem = self.upstream.__next__()
        if not self._satisfied:
            while not self.until(elem):
                elem = self.upstream.__next__()
            self._satisfied = True
        return elem


############
# take #
############


class CountTakeIterator(_BaseOperationIterator[T, T]):
    __slots__ = ("_remaining_to_take",)

    def __init__(self, upstream: ClosableIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_take = count

    def __next__(self) -> T:
        if self._remaining_to_take <= 0:
            self._attempt_close_and_stop()
        elem = self.upstream.__next__()
        self._remaining_to_take -= 1
        return elem


class PredicateTakeIterator(_BaseOperationIterator[T, T]):
    __slots__ = ("until", "_satisfied")

    def __init__(
        self, upstream: ClosableIterator[T], until: Callable[[T], object]
    ) -> None:
        super().__init__(upstream)
        self.until = until
        self._satisfied = False

    def __next__(self) -> T:
        if self._satisfied:
            self._attempt_close_and_stop()
        elem = self.upstream.__next__()
        if self.until(elem):
            self._satisfied = True
            return self.__next__()
        return elem


#######
# map #
#######


class MapIterator(map, ClosableIterator[U], Generic[T, U]):
    __slots__ = ("upstream", "_safe_close_upstream", "_closed", "into")
    upstream: Iterator[T]
    _closed: bool
    _safe_close_upstream: Callable[[], None]
    into: Callable[[T], U]

    def __new__(cls, into: Callable[[T], U], upstream: Iterator[T]) -> "MapIterator":
        if isinstance(upstream, GuardedIterator):
            safe_close_upstream = upstream.safe_close_iterator
            upstream = upstream.iterator
        else:
            safe_close_upstream = safe_close_fn(upstream)
        self = super().__new__(cls, into, upstream)
        self.upstream = upstream
        self._safe_close_upstream = safe_close_upstream
        self._closed = False
        self.into = into
        return self

    def close(self) -> None:
        if not self._closed:
            self._safe_close_upstream()
            self._closed = True


##########
# filter #
##########


class FilterIterator(filter, ClosableIterator[T]):
    __slots__ = ("upstream", "_safe_close_upstream", "_closed", "where")
    upstream: Iterator[T]
    _closed: bool
    _safe_close_upstream: Callable[[], None]
    where: Callable[[T], object]

    def __new__(
        cls, where: Callable[[T], object], upstream: Iterator[T]
    ) -> "FilterIterator":
        if isinstance(upstream, GuardedIterator):
            safe_close_upstream = upstream.safe_close_iterator
            upstream = upstream.iterator
        else:
            safe_close_upstream = safe_close_fn(upstream)
        self = super().__new__(cls, where, upstream)
        self.upstream = upstream
        self._safe_close_upstream = safe_close_upstream
        self._closed = False
        self.where = where
        return self

    def close(self) -> None:
        if not self._closed:
            self._safe_close_upstream()
            self._closed = True


###########
# observe #
###########


class PowerObserveIterator(_BaseObserveIterator[T]):
    __slots__ = ("base",)

    def __init__(
        self,
        upstream: ClosableIterator[T],
        subject: str,
        do: Callable[[Observation], object],
        base: int = 2,
    ) -> None:
        super().__init__(upstream, subject, do)
        self.base = base

    def _threshold(self, observed: int) -> int:
        return self.base * observed


class EveryIntObserveIterator(_BaseObserveIterator[T]):
    __slots__ = ("every",)

    def __init__(
        self,
        upstream: ClosableIterator[T],
        subject: str,
        every: int,
        do: Callable[[Observation], object],
    ) -> None:
        super().__init__(upstream, subject, do)
        self.every = every

    def _threshold(self, observed: int) -> int:
        if not observed:
            return 0
        if observed == 1:
            return self.every
        return observed + self.every


class ThrottleIterator(_BaseOperationIterator[T, T]):
    __slots__ = (
        "up_to",
        "_window_seconds",
        "_emission_timestamps",
        "_in_flight_elem",
        "_in_flight_error",
    )

    def __init__(
        self,
        upstream: ClosableIterator[T],
        up_to: int,
        per: datetime.timedelta,
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to
        self._window_seconds = per.total_seconds()
        self._emission_timestamps: Deque[float] = deque()
        self._in_flight_elem: Deque[T] = deque(maxlen=1)
        self._in_flight_error: Deque[Exception] = deque(maxlen=1)

    def _sleep(self) -> None:
        # did we reach `up_to` emissions?
        if len(self._emission_timestamps) >= self.up_to:
            # sleep until the oldest emission leaves the window
            oldest_leaves_window_at = (
                self._emission_timestamps[0] + self._window_seconds
            )
            time.sleep(max(0, oldest_leaves_window_at - time.perf_counter()))
            # remove the oldest emission
            self._emission_timestamps.popleft()
        # register the new emission
        self._emission_timestamps.append(time.perf_counter())

    def __next__(self) -> T:
        try:
            if self._in_flight_error:
                raise self._in_flight_error[0]
            if not self._in_flight_elem:
                self._in_flight_elem.append(self.upstream.__next__())
            self._sleep()
            return self._in_flight_elem.pop()
        except StopIteration:
            raise
        except Exception as e:
            if not self._in_flight_error:
                self._in_flight_error.append(e)
            self._sleep()
            raise self._in_flight_error.pop()


##########################
# concurrent map/flatten #
##########################
