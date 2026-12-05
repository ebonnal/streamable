import datetime
from concurrent.futures import Executor, ThreadPoolExecutor
from operator import itemgetter
from typing import (
    AsyncIterable,
    Callable,
    Iterable,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)

from streamable._async import _concurrent, _sequential
from streamable._tools._async import AsyncCallable, is_async_callable
from streamable._tools._func import asyncify
from streamable._tools._iter import ClosableAsyncIterator
from streamable._tools._observation import Observation

T = TypeVar("T")
U = TypeVar("U")
Exc = TypeVar("Exc", bound=Exception)


def buffer(
    upstream: ClosableAsyncIterator[T],
    up_to: int,
) -> ClosableAsyncIterator[T]:
    return _concurrent.BufferAsyncIterator(upstream, up_to)


def catch(
    upstream: ClosableAsyncIterator[T],
    errors: Union[Type[Exc], Tuple[Type[Exc], ...]],
    *,
    where: Optional[Union[Callable[[Exc], object], AsyncCallable[Exc, object]]] = None,
    replace: Optional[Union[Callable[[Exc], U], AsyncCallable[Exc, U]]] = None,
    do: Optional[Union[Callable[[Exc], object], AsyncCallable[Exc, object]]] = None,
    stop: bool = False,
) -> ClosableAsyncIterator[Union[T, U]]:
    return _sequential.CatchAsyncIterator(
        upstream,
        errors,
        where=asyncify(where),
        replace=asyncify(replace),
        do=asyncify(do),
        stop=stop,
    )


def filter(
    where: Union[Callable[[T], object], AsyncCallable[T, object]],
    upstream: ClosableAsyncIterator[T],
) -> ClosableAsyncIterator[T]:
    return _sequential.FilterAsyncIterator(upstream, asyncify(where))


def flatten(
    upstream: ClosableAsyncIterator[Union[Iterable[T], AsyncIterable[T]]],
    *,
    concurrency: Union[int, ThreadPoolExecutor] = 1,
    as_completed: bool = False,
) -> ClosableAsyncIterator[T]:
    if concurrency == 1:
        return _sequential.FlattenAsyncIterator(upstream)
    return _concurrent.ConcurrentFlattenAsyncIterator(
        upstream,
        concurrency=concurrency,
        as_completed=as_completed,
    )


def group(
    upstream: ClosableAsyncIterator[T],
    up_to: Optional[int] = None,
    *,
    within: Optional[datetime.timedelta] = None,
    by: Union[None, Callable[[T], U], AsyncCallable[T, U]] = None,
) -> Union[ClosableAsyncIterator[List[T]], ClosableAsyncIterator[Tuple[U, List[T]]]]:
    if within is None:
        if by is None:
            return _sequential.GroupAsyncIterator(upstream, up_to=up_to)
        return _sequential.FlattenAsyncIterator(
            _sequential.GroupByAsyncIterator(upstream, by=asyncify(by), up_to=up_to)
        )
    if by is None:
        return _sequential.MapAsyncIterator(
            _concurrent.GroupByWithinAsyncIterator(
                upstream,
                by=asyncify(lambda _: None),
                up_to=up_to,
                within=within,
            ),
            asyncify(itemgetter(1)),
        )
    return _concurrent.GroupByWithinAsyncIterator(
        upstream, by=asyncify(by), up_to=up_to, within=within
    )


def map(
    into: Union[Callable[[T], U], AsyncCallable[T, U]],
    upstream: ClosableAsyncIterator[T],
    *,
    concurrency: Union[int, Executor] = 1,
    as_completed: bool = False,
) -> ClosableAsyncIterator[U]:
    if concurrency == 1:
        return _sequential.MapAsyncIterator(upstream, asyncify(into))
    if is_async_callable(into):
        return _concurrent.AsyncConcurrentMapAsyncIterator(
            upstream,
            into,
            concurrency=concurrency,
            as_completed=as_completed,
        )
    else:
        return _concurrent.ExecutorConcurrentMapAsyncIterator(
            upstream,
            cast(Callable[[T], U], into),
            concurrency=concurrency,
            as_completed=as_completed,
        )


def observe(
    upstream: ClosableAsyncIterator[T],
    subject: str,
    every: Union[None, int, datetime.timedelta],
    do: Union[
        Callable[[Observation], object],
        AsyncCallable[Observation, object],
    ],
) -> ClosableAsyncIterator[T]:
    if every is None:
        return _sequential.PowerObserveAsyncIterator(upstream, subject, asyncify(do))
    elif isinstance(every, int):
        return _sequential.EveryIntObserveAsyncIterator(
            upstream, subject, every, asyncify(do)
        )
    return _concurrent.EveryIntervalObserveAsyncIterator(
        upstream, subject, every, asyncify(do)
    )


def skip(
    upstream: ClosableAsyncIterator[T],
    until: Union[int, Callable[[T], object], AsyncCallable[T, object]],
) -> ClosableAsyncIterator[T]:
    if isinstance(until, int):
        return _sequential.CountSkipAsyncIterator(upstream, until)
    return _sequential.PredicateSkipAsyncIterator(upstream, asyncify(until))


def take(
    upstream: ClosableAsyncIterator[T],
    until: Union[int, Callable[[T], object], AsyncCallable[T, object]],
) -> ClosableAsyncIterator[T]:
    if isinstance(until, int):
        return _sequential.CountTakeAsyncIterator(upstream, until)
    return _sequential.PredicateTakeAsyncIterator(upstream, asyncify(until))


def throttle(
    upstream: ClosableAsyncIterator[T],
    count: int,
    *,
    per: datetime.timedelta,
) -> ClosableAsyncIterator[T]:
    return _sequential.ThrottleAsyncIterator(upstream, count, per)
