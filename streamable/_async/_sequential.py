"""
The sequential async operators: the twins of `streamable._sync._sequential`, with the same shape (the sync ones are shaped for mypyc).
"""

import asyncio
import datetime
import sys
import time
from typing import (
    Any,
    AsyncIterable,
    AsyncIterator,
    Dict,
    Final,
    Iterable,
    List,
    Optional,
    Tuple,
    Type,
    Union,
    cast,
)

from streamable._async._base import (
    Exc,
    T,
    U,
    _BaseObserveAsyncIterator,
    _BaseOperationAsyncIterator,
)
from streamable._tools._async import (
    AsyncCallable,
)
from streamable._tools._iter import (
    ClosableAsyncIterator,
    SyncToClosableAsyncIterator,
    empty_aiter,
    safe_aclose_fn,
)
from streamable._tools._observation import Observation
from streamable._tools._validation import validate_iterable

# never mutated
_EMPTY_LIST: Final[List[Any]] = []


class CatchAsyncIterator(_BaseOperationAsyncIterator[T, Union[T, U]]):
    __slots__ = ("errors", "where", "replace", "do", "stop", "_stopped")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        errors: Union[Type[Exc], Tuple[Type[Exc], ...]],
        where: Optional[AsyncCallable[Exc, object]],
        replace: Optional[AsyncCallable[Exc, U]],
        do: Optional[AsyncCallable[Exc, object]],
        stop: bool,
    ) -> None:
        super().__init__(upstream)
        self.errors = errors
        self.where = where
        self.replace = replace
        self.do = do
        self.stop = stop
        self._stopped = False

    async def __anext__(self) -> Union[T, U]:
        while True:
            if self._stopped:
                await self._attempt_aclose_then_stop()
            try:
                return await self._upstream_anext()
            except StopAsyncIteration:
                raise
            except self.errors as e:
                if self.where is None or await self.where(e):
                    if self.stop:
                        self._stopped = True
                    if self.do is not None:
                        await self.do(e)
                    if self.replace is not None:
                        return await self.replace(e)
                    continue
                raise


# kinds of the iterables to flatten
_ASYNC_OWNED: Final = 0
_ASYNC_NOT_OWNED: Final = 1
_SYNC_OWNED: Final = 2
_SYNC_NOT_OWNED: Final = 3

# per type (bounded: keeps the types alive)
_FLATTEN_KINDS: Final[Dict[type, int]] = {}
_FLATTEN_KINDS_MAX_SIZE: Final = 1024


def _flatten_kind(iterable: object) -> int:
    validate_iterable(cast(Iterable[Any], iterable))
    if hasattr(type(iterable), "__aiter__"):
        if hasattr(type(iterable), "__anext__"):
            return _ASYNC_NOT_OWNED
        return _ASYNC_OWNED
    if hasattr(type(iterable), "__next__"):
        return _SYNC_NOT_OWNED
    return _SYNC_OWNED


class FlattenAsyncIterator(
    _BaseOperationAsyncIterator[Union[Iterable[T], AsyncIterable[T]], T]
):
    __slots__ = ("_iterator", "_iterator_owned", "_list", "_tuple", "_index")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[Union[Iterable[T], AsyncIterable[T]]],
    ) -> None:
        super().__init__(upstream)
        self._iterator: AsyncIterator[T] = empty_aiter
        self._iterator_owned: bool = False
        # a `list` or `tuple` is iterated by index, as its iterator would
        self._list: List[T] = _EMPTY_LIST
        self._tuple: Tuple[T, ...] = ()
        self._index = 0

    async def __anext__(self) -> T:
        while True:
            index = self._index
            if index < len(self._list):
                self._index = index + 1
                return self._list[index]
            if index < len(self._tuple):
                self._index = index + 1
                return self._tuple[index]
            async for elem in self._iterator:
                return elem
            self._iterator = empty_aiter
            async for iterable in self.upstream:
                break
            else:
                raise StopAsyncIteration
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
            if kind <= _ASYNC_NOT_OWNED:
                self._iterator_owned = kind == _ASYNC_OWNED
                self._iterator = cast(AsyncIterable[T], iterable).__aiter__()
            else:
                self._iterator_owned = kind == _SYNC_OWNED
                iterator = iter(cast(Iterable[T], iterable))
                self._iterator = SyncToClosableAsyncIterator(iterator)

    async def aclose(self) -> None:
        if not self._closed:
            if self._iterator_owned:
                await safe_aclose_fn(self._iterator)()
            await self._safe_aclose_upstream()
            self._closed = True


class GroupAsyncIterator(_BaseOperationAsyncIterator[T, List[T]]):
    __slots__ = ("up_to", "_group", "_to_raise")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        up_to: Optional[int],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or sys.maxsize
        self._group: List[T] = []
        self._to_raise: Optional[Exception] = None

    async def __anext__(self) -> List[T]:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        group = self._group
        up_to = self.up_to
        try:
            async for elem in self.upstream:
                group.append(elem)
                if len(group) >= up_to:
                    break
            else:
                raise StopAsyncIteration
        except Exception as e:
            if not group:
                raise
            self._to_raise = e
        self._group = []
        return group


class GroupByAsyncIterator(_BaseOperationAsyncIterator[T, Iterable[Tuple[U, List[T]]]]):
    __slots__ = ("up_to", "by", "_groups", "_to_raise")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        up_to: Optional[int],
        by: AsyncCallable[T, U],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or sys.maxsize
        self.by = by
        self._groups: Dict[U, List[T]] = {}
        self._to_raise: Optional[Exception] = None

    async def __anext__(self) -> Iterable[Tuple[U, List[T]]]:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        groups = self._groups
        up_to = self.up_to
        by = self.by
        try:
            async for elem in self.upstream:
                key = await by(elem)
                group = groups.get(key)
                if group is None:
                    group = []
                    groups[key] = group
                group.append(elem)
                if len(group) == up_to:
                    del groups[key]
                    return ((key, group),)
            raise StopAsyncIteration
        except Exception as e:
            if not groups:
                raise
            self._to_raise = e
            self._groups = {}
            return groups.items()


class CountSkipAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("_remaining_to_skip",)

    def __init__(self, upstream: ClosableAsyncIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_skip = count

    async def __anext__(self) -> T:
        if self._remaining_to_skip > 0:
            async for _ in self.upstream:
                # do not count exceptions as skipped elements
                self._remaining_to_skip -= 1
                if self._remaining_to_skip <= 0:
                    break
            else:
                raise StopAsyncIteration
        return await self._upstream_anext()


class PredicateSkipAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("until", "_satisfied")

    def __init__(
        self, upstream: ClosableAsyncIterator[T], until: AsyncCallable[T, object]
    ) -> None:
        super().__init__(upstream)
        self.until = until
        self._satisfied = False

    async def __anext__(self) -> T:
        if not self._satisfied:
            until = self.until
            async for elem in self.upstream:
                if await until(elem):
                    self._satisfied = True
                    return elem
            raise StopAsyncIteration
        return await self._upstream_anext()


class CountTakeAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("_remaining_to_take",)

    def __init__(self, upstream: ClosableAsyncIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_take = count

    async def __anext__(self) -> T:
        if self._remaining_to_take <= 0:
            await self._attempt_aclose_then_stop()
        elem = await self._upstream_anext()
        self._remaining_to_take -= 1
        return elem


class PredicateTakeAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("until", "_satisfied")

    def __init__(
        self, upstream: ClosableAsyncIterator[T], until: AsyncCallable[T, object]
    ) -> None:
        super().__init__(upstream)
        self.until = until
        self._satisfied = False

    async def __anext__(self) -> T:
        if self._satisfied:
            await self._attempt_aclose_then_stop()
        elem = await self._upstream_anext()
        if await self.until(elem):
            self._satisfied = True
            return await self.__anext__()
        return elem


class MapAsyncIterator(_BaseOperationAsyncIterator[T, U]):
    __slots__ = ("into",)

    def __init__(
        self, upstream: ClosableAsyncIterator[T], into: AsyncCallable[T, U]
    ) -> None:
        super().__init__(upstream)
        self.into = into

    async def __anext__(self) -> U:
        return await self.into(await self.upstream.__anext__())


class FilterAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("where",)

    def __init__(
        self, upstream: ClosableAsyncIterator[T], where: AsyncCallable[T, object]
    ) -> None:
        super().__init__(upstream)
        self.where = where

    async def __anext__(self) -> T:
        while True:
            elem = await self.upstream.__anext__()
            if await self.where(elem):
                return elem


class PowerObserveAsyncIterator(_BaseObserveAsyncIterator[T]):
    __slots__ = ("base",)

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        subject: str,
        do: AsyncCallable[Observation, object],
        base: int = 2,
    ) -> None:
        super().__init__(upstream, subject, do)
        self.base = base

    def _threshold(self, observed: int) -> int:
        return self.base * observed


class EveryIntObserveAsyncIterator(_BaseObserveAsyncIterator[T]):
    __slots__ = ("every",)

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        subject: str,
        every: int,
        do: AsyncCallable[Observation, object],
    ) -> None:
        super().__init__(upstream, subject, do)
        self.every = every

    def _threshold(self, observed: int) -> int:
        if not observed:
            return 0
        if observed == 1:
            return self.every
        return observed + self.every


class ThrottleAsyncIterator(_BaseOperationAsyncIterator[T, T]):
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
        upstream: ClosableAsyncIterator[T],
        up_to: int,
        per: datetime.timedelta,
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to
        self._window_seconds = per.total_seconds()
        # the last `up_to` emissions, as a ring starting at `_oldest_emission`
        self._emission_timestamps: List[float] = []
        self._oldest_emission = 0
        # what an interrupted `__anext__` left in flight
        self._elem_in_flight = False
        self._in_flight_elem: Optional[T] = None
        self._in_flight_error: Optional[Exception] = None

    async def _sleep(self) -> None:
        timestamps = self._emission_timestamps
        # did we reach `up_to` emissions?
        if len(timestamps) >= self.up_to:
            oldest = self._oldest_emission
            # sleep until the oldest emission leaves the window
            delay = timestamps[oldest] + self._window_seconds - time.perf_counter()
            await asyncio.sleep(delay if delay > 0 else 0)
            # replace the oldest emission by the new one
            timestamps[oldest] = time.perf_counter()
            self._oldest_emission = oldest + 1 if oldest + 1 < self.up_to else 0
        else:
            # register the new emission
            timestamps.append(time.perf_counter())

    async def __anext__(self) -> T:
        error = self._in_flight_error
        if error is not None:
            await self._sleep()
            self._in_flight_error = None
            raise error
        if not self._elem_in_flight:
            try:
                self._in_flight_elem = await self._upstream_anext()
            except StopAsyncIteration:
                raise
            except Exception as e:
                self._in_flight_error = e
                await self._sleep()
                self._in_flight_error = None
                raise
            self._elem_in_flight = True
        await self._sleep()
        elem = cast(T, self._in_flight_elem)
        self._elem_in_flight = False
        self._in_flight_elem = None
        return elem
