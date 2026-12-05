"""
The sequential sync operators, compiled by mypyc along with `streamable._sync._base` where possible (see `setup.py`).

What makes the compiled code fast:
- single pulls call the upstream's `__next__`, bound once,
- pulls of many elements in one call use `for` loops (compiled to direct `tp_iternext` calls, no `StopIteration` raised on exhaustion): they call the iterator's `__iter__` once per call, which iterators must implement as `return self`,
- `.flatten` iterates lists and tuples by index, and caches the kinds of the other iterables per type,
- the long loops that run no Python code enter an interpreted function every now and then (`_BREATHE_MASK`),
- `.observe` caches the elements count of its next observation.

Their async twins in `streamable._async._sequential` have the same shape.
"""

import datetime
import sys
import time
from typing import (
    Any,
    AsyncIterable,
    Callable,
    Dict,
    Final,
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
from streamable._tools._func import noop
from streamable._tools._iter import (
    AsyncToSyncIterator,
    ClosableIterator,
    safe_close_fn,
)
from streamable._tools._observation import Observation
from streamable._tools._validation import validate_iterable

# Compiled loops never reach the eval breaker: entering an interpreted function
# every that many iterations lets the signal handlers run (Ctrl+C) and the other
# threads take the GIL.
_BREATHE_MASK: Final = (1 << 14) - 1

# exhausted, and cheap to pull from (unlike `empty_iter`, a Python class)
_EMPTY_ITER: Final[Iterator[Any]] = iter(())
# never mutated
_EMPTY_LIST: Final[List[Any]] = []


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
                return self._upstream_next()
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


# kinds of the iterables to flatten
_SYNC_OWNED: Final = 0
_SYNC_NOT_OWNED: Final = 1
_ASYNC_OWNED: Final = 2
_ASYNC_NOT_OWNED: Final = 3

# per type (bounded: keeps the types alive)
_FLATTEN_KINDS: Final[Dict[type, int]] = {}
_FLATTEN_KINDS_MAX_SIZE: Final = 1024


def _flatten_kind(iterable: object) -> int:
    validate_iterable(cast(Iterable[Any], iterable))
    if hasattr(type(iterable), "__iter__"):
        if hasattr(type(iterable), "__next__"):
            return _SYNC_NOT_OWNED
        return _SYNC_OWNED
    if hasattr(type(iterable), "__anext__"):
        return _ASYNC_NOT_OWNED
    return _ASYNC_OWNED


class FlattenIterator(_BaseOperationIterator[Union[Iterable[T], AsyncIterable[T]], T]):
    __slots__ = ("_iterator", "_iterator_owned", "_list", "_tuple", "_index")

    def __init__(
        self,
        upstream: ClosableIterator[Union[Iterable[T], AsyncIterable[T]]],
    ) -> None:
        super().__init__(upstream)
        self._iterator: Iterator[T] = _EMPTY_ITER
        self._iterator_owned: bool = False
        # a `list` or `tuple` is iterated by index, as its iterator would
        self._list: List[T] = _EMPTY_LIST
        self._tuple: Tuple[T, ...] = ()
        self._index = 0

    def __next__(self) -> T:
        while True:
            index = self._index
            if index < len(self._list):
                self._index = index + 1
                return self._list[index]
            if index < len(self._tuple):
                self._index = index + 1
                return self._tuple[index]
            for elem in self._iterator:
                return elem
            self._iterator = _EMPTY_ITER
            for iterable in self.upstream:
                break
            else:
                raise StopIteration
            self._index = 0
            if type(iterable) is list:
                self._list = cast(List[T], iterable)
                self._tuple = ()
                self._iterator_owned = False
                continue
            self._list = _EMPTY_LIST
            if type(iterable) is tuple:
                self._tuple = cast(Tuple[T, ...], iterable)
                self._iterator_owned = False
                continue
            self._tuple = ()
            kind = _FLATTEN_KINDS.get(type(iterable), -1)
            if kind < 0:
                kind = _flatten_kind(iterable)
                if len(_FLATTEN_KINDS) < _FLATTEN_KINDS_MAX_SIZE:
                    _FLATTEN_KINDS[type(iterable)] = kind
            if kind <= _SYNC_NOT_OWNED:
                self._iterator_owned = kind == _SYNC_OWNED
                self._iterator = iter(cast(Iterable[T], iterable))
            else:
                self._iterator_owned = True
                iterator = cast(AsyncIterable[T], iterable).__aiter__()
                self._iterator = AsyncToSyncIterator(
                    iterator, owned=kind == _ASYNC_OWNED
                )

    def close(self) -> None:
        if not self._closed:
            if self._iterator_owned:
                safe_close_fn(self._iterator)()
            self._safe_close_upstream()
            self._closed = True


class GroupIterator(_BaseOperationIterator[T, List[T]]):
    __slots__ = ("up_to", "_group", "_to_raise")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        up_to: Optional[int],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or sys.maxsize
        self._group: List[T] = []
        self._to_raise: Optional[Exception] = None

    def __next__(self) -> List[T]:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        group = self._group
        up_to = self.up_to
        try:
            for elem in self.upstream:
                group.append(elem)
                if len(group) >= up_to:
                    break
                if not len(group) & _BREATHE_MASK:
                    noop()
            else:
                raise StopIteration
        except Exception as e:
            if not group:
                raise
            self._to_raise = e
        self._group = []
        return group


class GroupByIterator(_BaseOperationIterator[T, Iterable[Tuple[U, List[T]]]]):
    __slots__ = ("up_to", "by", "_groups", "_to_raise")

    def __init__(
        self,
        upstream: ClosableIterator[T],
        up_to: Optional[int],
        by: Callable[[T], U],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or sys.maxsize
        self.by = by
        self._groups: Dict[U, List[T]] = {}
        self._to_raise: Optional[Exception] = None

    # `Any`: mypyc would unbox a returned tuple, breaking `tp_iternext`
    def __next__(self) -> Any:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        groups = self._groups
        up_to = self.up_to
        by = self.by
        pulled = 0
        try:
            for elem in self.upstream:
                pulled += 1
                if not pulled & _BREATHE_MASK:
                    noop()
                key = by(elem)
                group = groups.get(key)
                if group is None:
                    group = []
                    groups[key] = group
                group.append(elem)
                if len(group) == up_to:
                    del groups[key]
                    return ((key, group),)
            raise StopIteration
        except Exception as e:
            if not groups:
                raise
            self._to_raise = e
            self._groups = {}
            return groups.items()


class CountSkipIterator(_BaseOperationIterator[T, T]):
    __slots__ = ("_remaining_to_skip",)

    def __init__(self, upstream: ClosableIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_skip = count

    def __next__(self) -> T:
        if self._remaining_to_skip > 0:
            for _ in self.upstream:
                # do not count exceptions as skipped elements
                self._remaining_to_skip -= 1
                if self._remaining_to_skip <= 0:
                    break
                if not self._remaining_to_skip & _BREATHE_MASK:
                    noop()
            else:
                raise StopIteration
        return self._upstream_next()


class PredicateSkipIterator(_BaseOperationIterator[T, T]):
    __slots__ = ("until", "_satisfied")

    def __init__(
        self, upstream: ClosableIterator[T], until: Callable[[T], object]
    ) -> None:
        super().__init__(upstream)
        self.until = until
        self._satisfied = False

    def __next__(self) -> T:
        if not self._satisfied:
            until = self.until
            pulled = 0
            for elem in self.upstream:
                pulled += 1
                if not pulled & _BREATHE_MASK:
                    noop()
                if until(elem):
                    self._satisfied = True
                    return elem
            raise StopIteration
        return self._upstream_next()


class CountTakeIterator(_BaseOperationIterator[T, T]):
    __slots__ = ("_remaining_to_take",)

    def __init__(self, upstream: ClosableIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_take = count

    def __next__(self) -> T:
        if self._remaining_to_take <= 0:
            self._attempt_close_and_stop()
        elem = self._upstream_next()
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
        elem = self._upstream_next()
        if self.until(elem):
            self._satisfied = True
            return self.__next__()
        return elem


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
        "_oldest_emission",
        "_elem_in_flight",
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
        # the last `up_to` emissions, as a ring starting at `_oldest_emission`
        self._emission_timestamps: List[float] = []
        self._oldest_emission = 0
        # what an interrupted `__next__` left in flight
        self._elem_in_flight = False
        self._in_flight_elem: Optional[T] = None
        self._in_flight_error: Optional[Exception] = None

    def _sleep(self) -> None:
        timestamps = self._emission_timestamps
        # did we reach `up_to` emissions?
        if len(timestamps) >= self.up_to:
            oldest = self._oldest_emission
            # sleep until the oldest emission leaves the window
            delay = timestamps[oldest] + self._window_seconds - time.perf_counter()
            time.sleep(delay if delay > 0 else 0)
            # replace the oldest emission by the new one
            timestamps[oldest] = time.perf_counter()
            self._oldest_emission = oldest + 1 if oldest + 1 < self.up_to else 0
        else:
            # register the new emission
            timestamps.append(time.perf_counter())

    def __next__(self) -> T:
        error = self._in_flight_error
        if error is not None:
            self._sleep()
            self._in_flight_error = None
            raise error
        if not self._elem_in_flight:
            try:
                self._in_flight_elem = self._upstream_next()
            except StopIteration:
                raise
            except Exception as e:
                self._in_flight_error = e
                self._sleep()
                self._in_flight_error = None
                raise
            self._elem_in_flight = True
        self._sleep()
        elem = cast(T, self._in_flight_elem)
        self._elem_in_flight = False
        self._in_flight_elem = None
        return elem
