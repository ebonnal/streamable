import datetime
from concurrent.futures import Executor, ThreadPoolExecutor
from operator import itemgetter
from typing import (
    AsyncIterable,
    Callable,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
)

from streamable._sync import _builtins_based, _concurrent, _sequential
from streamable._tools._iter import ClosableIterator
from streamable._tools._observation import Observation

T = TypeVar("T")
U = TypeVar("U")
Exc = TypeVar("Exc", bound=Exception)


def buffer(
    upstream: ClosableIterator[T],
    up_to: int,
) -> ClosableIterator[T]:
    return _concurrent.BufferIterator(upstream, up_to)


def catch(
    upstream: ClosableIterator[T],
    errors: Union[Type[Exc], Tuple[Type[Exc], ...]],
    *,
    where: Optional[Callable[[Exc], object]] = None,
    replace: Optional[Callable[[Exc], U]] = None,
    do: Optional[Callable[[Exc], object]] = None,
    stop: bool = False,
) -> ClosableIterator[Union[T, U]]:
    return _sequential.CatchIterator(
        upstream,
        errors,
        where=where,
        replace=replace,
        do=do,
        stop=stop,
    )


def filter(
    where: Callable[[T], object],
    upstream: ClosableIterator[T],
) -> ClosableIterator[T]:
    return _builtins_based.FilterIterator(where, upstream)


def flatten(
    upstream: ClosableIterator[Union[Iterable[T], AsyncIterable[T]]],
    *,
    concurrency: Union[int, ThreadPoolExecutor] = 1,
    as_completed: bool = False,
) -> ClosableIterator[T]:
    if concurrency == 1:
        return _sequential.FlattenIterator(upstream)
    return _concurrent.ConcurrentFlattenIterator(
        upstream,
        concurrency=concurrency,
        as_completed=as_completed,
    )


def group(
    upstream: ClosableIterator[T],
    up_to: Optional[int] = None,
    *,
    within: Optional[datetime.timedelta] = None,
    by: Union[None, Callable[[T], U]] = None,
) -> Union[Iterator[List[T]], Iterator[Tuple[U, List[T]]]]:
    if within is None:
        if by is None:
            return _sequential.GroupIterator(upstream, up_to=up_to)
        return _sequential.FlattenIterator(
            _sequential.GroupByIterator(upstream, by=by, up_to=up_to)
        )
    if by is None:
        return _builtins_based.MapIterator(
            itemgetter(1),
            _concurrent.GroupByWithinIterator(
                upstream, by=lambda _: None, up_to=up_to, within=within
            ),
        )
    return _concurrent.GroupByWithinIterator(
        upstream, by=by, up_to=up_to, within=within
    )


def map(
    into: Callable[[T], U],
    upstream: ClosableIterator[T],
    *,
    concurrency: Union[int, Executor] = 1,
    as_completed: bool = False,
) -> ClosableIterator[U]:
    if concurrency == 1:
        return _builtins_based.MapIterator(into, upstream)
    else:
        return _concurrent.ConcurrentMapIterator(
            upstream,
            into,
            concurrency=concurrency,
            as_completed=as_completed,
        )


def observe(
    upstream: ClosableIterator[T],
    subject: str,
    every: Union[None, int, datetime.timedelta],
    do: Callable[[Observation], object],
) -> ClosableIterator[T]:
    if every is None:
        return _sequential.PowerObserveIterator(upstream, subject, do)
    elif isinstance(every, int):
        return _sequential.EveryIntObserveIterator(upstream, subject, every, do)
    return _concurrent.EveryIntervalObserveIterator(upstream, subject, every, do)


def skip(
    upstream: ClosableIterator[T],
    until: Union[int, Callable[[T], object]],
) -> ClosableIterator[T]:
    if isinstance(until, int):
        return _sequential.CountSkipIterator(upstream, until)
    return _sequential.PredicateSkipIterator(upstream, until)


def take(
    upstream: ClosableIterator[T],
    until: Union[int, Callable[[T], object]],
) -> ClosableIterator[T]:
    if isinstance(until, int):
        return _sequential.CountTakeIterator(upstream, until)
    return _sequential.PredicateTakeIterator(upstream, until)


def throttle(
    upstream: ClosableIterator[T],
    count: int,
    *,
    per: datetime.timedelta,
) -> ClosableIterator[T]:
    return _sequential.ThrottleIterator(upstream, count, per)
