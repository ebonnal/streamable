import asyncio
import datetime
import time
from collections import defaultdict, deque
from typing import (
    AsyncIterable,
    AsyncIterator,
    Deque,
    Dict,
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
                return await self.upstream.__anext__()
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


###########
# flatten #
###########


class FlattenAsyncIterator(
    _BaseOperationAsyncIterator[Union[Iterable[T], AsyncIterable[T]], T]
):
    __slots__ = ("_iterator", "_iterator_owned")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[Union[Iterable[T], AsyncIterable[T]]],
    ) -> None:
        super().__init__(upstream)
        self._iterator: AsyncIterator[T] = empty_aiter
        self._iterator_owned: bool = False

    async def __anext__(self) -> T:
        while True:
            try:
                return await self._iterator.__anext__()
            except StopAsyncIteration:
                self._iterator = empty_aiter
                iterable = await self.upstream.__anext__()
                validate_iterable(iterable)
                if hasattr(type(iterable), "__aiter__"):
                    self._iterator_owned = not hasattr(type(iterable), "__anext__")
                    self._iterator = cast(AsyncIterable[T], iterable).__aiter__()
                else:
                    self._iterator_owned = not hasattr(type(iterable), "__next__")
                    iterator = cast(Iterable[T], iterable).__iter__()
                    self._iterator = SyncToClosableAsyncIterator(iterator)

    async def aclose(self) -> None:
        if not self._closed:
            if self._iterator_owned:
                await safe_aclose_fn(self._iterator)()
            await self._safe_aclose_upstream()
            self._closed = True


#########
# group #
#########


class GroupAsyncIterator(_BaseOperationAsyncIterator[T, List[T]]):
    __slots__ = ("up_to", "_group", "_to_raise")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        up_to: Optional[int],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or cast(int, float("inf"))
        self._group: List[T] = []
        self._to_raise: Optional[Exception] = None

    async def __anext__(self) -> List[T]:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        while len(self._group) < self.up_to:
            try:
                self._group.append(await self.upstream.__anext__())
            except Exception as e:
                if self._group:
                    self._to_raise = e
                    break
                raise
        try:
            return self._group
        finally:
            self._group = []


class GroupByAsyncIterator(_BaseOperationAsyncIterator[T, Iterable[Tuple[U, List[T]]]]):
    __slots__ = ("up_to", "by", "_groups", "_to_raise")

    def __init__(
        self,
        upstream: ClosableAsyncIterator[T],
        up_to: Optional[int],
        by: AsyncCallable[T, U],
    ) -> None:
        super().__init__(upstream)
        self.up_to = up_to or cast(int, float("inf"))
        self.by = by
        self._groups: Dict[U, List[T]] = defaultdict(list)
        self._to_raise: Optional[Exception] = None

    async def __anext__(self) -> Iterable[Tuple[U, List[T]]]:
        if self._to_raise is not None:
            try:
                raise self._to_raise
            finally:
                self._to_raise = None
        while True:
            try:
                elem = await self.upstream.__anext__()
                key = await self.by(elem)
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


class CountSkipAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("_remaining_to_skip",)

    def __init__(self, upstream: ClosableAsyncIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_skip = count

    async def __anext__(self) -> T:
        while self._remaining_to_skip > 0:
            await self.upstream.__anext__()
            # do not count exceptions as skipped elements
            self._remaining_to_skip -= 1
        return await self.upstream.__anext__()


class PredicateSkipAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("until", "_satisfied")

    def __init__(
        self, upstream: ClosableAsyncIterator[T], until: AsyncCallable[T, object]
    ) -> None:
        super().__init__(upstream)
        self.until = until
        self._satisfied = False

    async def __anext__(self) -> T:
        elem = await self.upstream.__anext__()
        if not self._satisfied:
            while not await self.until(elem):
                elem = await self.upstream.__anext__()
            self._satisfied = True
        return elem


############
# take #
############


class CountTakeAsyncIterator(_BaseOperationAsyncIterator[T, T]):
    __slots__ = ("_remaining_to_take",)

    def __init__(self, upstream: ClosableAsyncIterator[T], count: int) -> None:
        super().__init__(upstream)
        self._remaining_to_take = count

    async def __anext__(self) -> T:
        if self._remaining_to_take <= 0:
            await self._attempt_aclose_then_stop()
        elem = await self.upstream.__anext__()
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
        elem = await self.upstream.__anext__()
        if await self.until(elem):
            self._satisfied = True
            return await self.__anext__()
        return elem


#######
# map #
#######


class MapAsyncIterator(_BaseOperationAsyncIterator[T, U]):
    __slots__ = ("into",)

    def __init__(
        self, upstream: ClosableAsyncIterator[T], into: AsyncCallable[T, U]
    ) -> None:
        super().__init__(upstream)
        self.into = into

    async def __anext__(self) -> U:
        return await self.into(await self.upstream.__anext__())


##########
# filter #
##########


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


###########
# observe #
###########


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
        self._emission_timestamps: Deque[float] = deque()
        self._in_flight_elem: Deque[T] = deque(maxlen=1)
        self._in_flight_error: Deque[Exception] = deque(maxlen=1)

    async def _sleep(self) -> None:
        # did we reach `up_to` emissions?
        if len(self._emission_timestamps) >= self.up_to:
            # sleep until the oldest emission leaves the window
            oldest_leaves_window_at = (
                self._emission_timestamps[0] + self._window_seconds
            )
            await asyncio.sleep(max(0, oldest_leaves_window_at - time.perf_counter()))
            # remove the oldest emission
            self._emission_timestamps.popleft()
        # register the new emission
        self._emission_timestamps.append(time.perf_counter())

    async def __anext__(self) -> T:
        try:
            if self._in_flight_error:
                raise self._in_flight_error[0]
            if not self._in_flight_elem:
                self._in_flight_elem.append(await self.upstream.__anext__())
            await self._sleep()
            return self._in_flight_elem.pop()
        except StopAsyncIteration:
            raise
        except Exception as e:
            if not self._in_flight_error:
                self._in_flight_error.append(e)
            await self._sleep()
            raise self._in_flight_error.pop()


##########################
# concurrent map/flatten #
##########################
