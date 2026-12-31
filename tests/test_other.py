import asyncio
import copy
import queue
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from datetime import timedelta
from typing import (
    Any,
    AsyncIterator,
    Callable,
    Coroutine,
    List,
    Type,
    Union,
)

import pytest

from streamable import stream
from tests.tools.error import TestBaseError
from tests.tools.func import (
    SLOW_IDENTITY_DURATION,
    async_throw_if_falsy_func,
    audit_awaitable,
    identity,
    noarg_asyncify,
    nothing,
    run_in_thread,
    slow_identity,
    throw_func,
    throw_if_falsy_func,
)
from tests.tools.iter import (
    ITERABLE_TYPES,
    IterableType,
    acount,
    aiter_or_iter,
    alist_or_list,
    anext_or_next,
    stopiteration_type,
    to_aiter,
)
from tests.tools.skip import mark_timing_sensitive
from tests.tools.source import INTEGERS, N, ints


def test_init() -> None:
    assert ints._source is INTEGERS
    assert ints.upstream is None
    assert ints.observe().source is INTEGERS


def test_attributes_immutability() -> None:
    with pytest.raises(AttributeError):
        ints.source = INTEGERS  # type: ignore
    with pytest.raises(AttributeError):
        ints.upstream = stream(INTEGERS)  # type: ignore


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_iter_source(itype: IterableType) -> None:
    it = aiter_or_iter(ints, itype)
    assert alist_or_list(stream(it), itype) == list(INTEGERS)


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_aiter_source(itype: IterableType) -> None:
    elements = list(range(10))

    async def aiterator() -> AsyncIterator[int]:
        for i in elements:
            yield i

    assert alist_or_list(stream(aiterator()), itype) == elements


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_source_function(itype: IterableType) -> None:
    it = ints.__iter__()

    def src() -> int:
        return next(it)

    assert alist_or_list(stream(src), itype) == list(INTEGERS)


@pytest.mark.asyncio
async def test_source_async_function() -> None:
    it = ints.__aiter__()

    async def src() -> int:
        return await it.__anext__()

    assert [i async for i in stream(src)] == list(INTEGERS)


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_source_type_error(itype: IterableType) -> None:
    with pytest.raises(
        TypeError,
        match=r"`source` must be Iterable or AsyncIterable or Callable but got: 1",
    ):
        aiter_or_iter(stream(1), itype)  # type: ignore


@pytest.mark.parametrize("adapt", [identity, noarg_asyncify])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_queue_source(
    itype: IterableType,
    adapt: Callable[[Any], Any],
) -> None:
    q: queue.Queue[int] = queue.Queue()

    for i in range(10):
        q.put(i)

    s: stream[int] = stream(adapt(lambda: q.get(timeout=0.2))).catch(
        queue.Empty, stop=True
    )
    assert alist_or_list(s, itype) == list(range(10))


@pytest.mark.asyncio
async def test_queue_source_async() -> None:
    q: asyncio.Queue[int] = asyncio.Queue()

    for i in range(10):
        await q.put(i)

    async def aget() -> int:
        return await asyncio.wait_for(q.get(), timeout=0.2)

    s = stream(aget).catch(asyncio.TimeoutError, stop=True)
    assert [i async for i in s] == list(range(10))


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_add(itype: IterableType) -> None:
    s1 = stream(range(10))
    s2 = stream(range(10, 20))
    s3 = stream(range(20, 30))
    assert alist_or_list(s1 + s2 + s3, itype) == list(range(30))
    assert s1 + s2 + s3 == s1 + s2 + s3

    union_stream: stream[Union[int, str]] = ints + ints.map(str)
    assert alist_or_list(union_stream, itype) == list(INTEGERS) + list(
        map(str, INTEGERS)
    )

    assert alist_or_list(ints + to_aiter(INTEGERS), itype) == list(INTEGERS) * 2


def test_call() -> None:
    store: List[int] = []
    pipeline = ints.do(store.append)
    assert pipeline() is pipeline
    assert store == list(INTEGERS)


def test_call_raises() -> None:
    with pytest.raises(ZeroDivisionError):
        stream([0]).map(lambda n: 1 / n)()


@pytest.mark.asyncio
async def test_await() -> None:
    store: List[int] = []
    pipeline = ints.map(store.append)
    assert (await pipeline) is pipeline
    assert store == list(INTEGERS)


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_multiple_iterations(itype: IterableType) -> None:
    for _ in range(2):
        assert alist_or_list(ints, itype) == list(INTEGERS)


def test_pipe() -> None:
    s = ints.pipe(stream.catch, ValueError, where=bool, replace=str)
    assert s == ints.catch(ValueError, where=bool, replace=str)


def test_deepcopy() -> None:
    s = stream([]).map(str)
    copied_s = copy.deepcopy(s)
    assert s == copied_s
    assert s is not copied_s
    assert s.source is not copied_s.source
    assert s.upstream is not copied_s.upstream


def test_copy() -> None:
    s = stream([]).map(str)
    copied_s = copy.copy(s)
    assert s == copied_s
    assert s is not copied_s
    assert s.source is copied_s.source
    assert s.upstream is copied_s.upstream


def test_slots() -> None:
    with pytest.raises(AttributeError):
        ints.__dict__


@mark_timing_sensitive
@pytest.mark.parametrize(
    "stream_factory",
    (
        lambda: ints.map(slow_identity, concurrency=N // 8),
        lambda: ints.map(
            slow_identity, concurrency=ThreadPoolExecutor(max_workers=N // 8)
        ),
        lambda: ints.map(lambda i: map(slow_identity, (i,))).flatten(
            concurrency=N // 8
        ),
    ),
)
@pytest.mark.asyncio
async def test_aiter_of_concurrent_sync_operations(
    stream_factory: Callable[[], stream],
) -> None:
    """
    A stream involving sync concurrent mapping/flattening should not block the event loop.
    The event loop should be free to orchestrate the launch of concurrent map/flatten sync
    tasks (running in executors), among multiple stream iterations.
    """
    s1 = stream_factory()
    count_audit = await audit_awaitable(acount(s1))

    async def parallel_counts(*streams: stream) -> List[int]:
        return list(await asyncio.gather(*(acount(s) for s in streams)))

    s2 = stream_factory()
    s3 = stream_factory()
    parallel_counts_audit = await audit_awaitable(parallel_counts(s1, s2, s3))
    assert parallel_counts_audit.result == [
        count_audit.result,
        count_audit.result,
        count_audit.result,
    ]
    assert parallel_counts_audit.duration == pytest.approx(
        count_audit.duration, rel=0.3
    )


def test_in() -> None:
    """stream behaves like a basic iterable for the `in` operator"""
    s = stream(map(str, ints))
    # finds 0
    assert "0" in s
    # finds 1
    assert "1" in s

    s = stream(map(str, ints))
    # finds 0
    assert "0" in s
    # doesn't find 0, exhausts the stream in the process
    assert "0" not in s
    # doesn't find 1 because the stream is exhausted
    assert "1" not in s

    # source that support multiple iteration:
    s = stream(ints.map(str))
    # finds 0
    assert "0" in s
    # finds 0 again on a fresh source
    assert "0" in s
    # finds 1 on a fresh source
    assert "1" in s


@pytest.mark.parametrize(
    "s",
    [
        ints,
        ints.catch(ValueError),
        ints.buffer(10),
        ints.do(str),
        ints.filter(lambda x: x % 2 == 0),
        ints.group(2).flatten(),
        ints.group(2).flatten(concurrency=2),
        ints.group(10),
        ints.group(10, by=lambda x: x % 2),
        ints.group(within=timedelta(seconds=1)),
        ints.map(str),
        ints.map(str, concurrency=2),
        ints.observe("ints", do=identity),
        ints.observe("ints", do=identity, every=N),
        ints.observe("ints", do=identity, every=timedelta(seconds=1)),
        ints.skip(10),
        ints.take(10),
        ints.throttle(N, per=timedelta(seconds=1)),
    ],
)
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_next_post_exhaustion(itype: IterableType, s: stream) -> None:
    """
    `__next__`/`__anext__` should raise `StopIteration`/`StopAsyncIteration`
    when called on an already exhausted iterator.
    """
    it = aiter_or_iter(s, itype)
    alist_or_list(it, itype)
    with pytest.raises((StopIteration, StopAsyncIteration)):
        anext_or_next(it, itype)


def test_stream_alias() -> None:
    from streamable import Stream

    assert stream is Stream


def test_loop_lifecycle() -> None:
    asyncio.get_event_loop_policy()._local._loop = None  # type: ignore

    def get_current_loop() -> asyncio.AbstractEventLoop:
        # return the loop set via set_event_loop
        return asyncio.get_event_loop_policy()._local._loop  # type: ignore

    # no loop set yet
    assert get_current_loop() is None
    s = stream([0, 0]).do(asyncio.sleep)
    # creating the stream does not set the loop
    assert get_current_loop() is None
    it = iter(s)
    # getting the iterator does not set the loop
    assert get_current_loop() is None
    assert next(it) == 0
    # the loop is not set by the first next
    assert get_current_loop() is None


@pytest.mark.xfail(
    sys.version_info < (3, 11),
    reason="asyncio.Runner added in version 3.11.",
    strict=True,
)
@pytest.mark.parametrize("in_thread", [False, True])
def test_sync_iteration_shares_the_runner(in_thread: bool) -> None:
    loops: List[asyncio.AbstractEventLoop] = []

    async def record_loop(x: int) -> int:
        loops.append(asyncio.get_running_loop())
        return x

    s = stream([0]).map(record_loop)
    addition_result: List[int] = []

    def add_streams_within_runner_context() -> None:
        with asyncio.Runner():
            addition_result.extend(s + s)

    if in_thread:
        run_in_thread(add_streams_within_runner_context)
    else:
        add_streams_within_runner_context()
    assert addition_result == [0, 0]
    assert loops[0] is loops[1]


@pytest.mark.parametrize(
    "s, expected_yields, expected_error, expected_yields_after",
    [
        (
            stream([1, 2, 3, 0, 4]).map(throw_if_falsy_func(TestBaseError)),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(throw_if_falsy_func(TestBaseError))
            .do(nothing, concurrency=2),
            [1],
            TestBaseError,
            [2, 3, 4],
        ),
        # error in mapped func, FIFO
        (
            stream([1, 2, 3, 0, 4]).do(
                throw_if_falsy_func(TestBaseError), concurrency=2
            ),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        # error in mapped func, FDFO
        (
            stream([1, 2, 3, 0, 4])
            .map(slow_identity)
            .do(throw_if_falsy_func(TestBaseError), concurrency=2, as_completed=True),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        # asyncio.CancelledError in mapped func, FIFO
        (
            stream([1, 2, 3, 0, 4])
            .map(slow_identity)
            .do(
                async_throw_if_falsy_func(asyncio.CancelledError),
                concurrency=2,
            ),
            [1, 2, 3],
            asyncio.CancelledError,
            [4],
        ),
        # asyncio.CancelledError in mapped func, FDFO
        (
            stream([1, 2, 3, 0, 4])
            .map(slow_identity)
            .do(
                async_throw_if_falsy_func(asyncio.CancelledError),
                concurrency=2,
                as_completed=True,
            ),
            [1, 2, 3],
            asyncio.CancelledError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(throw_if_falsy_func(TestBaseError))
            .group(1)
            .flatten(concurrency=2),
            [1, 2],
            TestBaseError,
            [3, 4],
        ),
        # BaseException thrown by inner iter
        (
            stream([1, 2, 3, 0, 4])
            .group(1)
            .map(lambda it: map(throw_if_falsy_func(TestBaseError), it))
            .flatten(concurrency=2),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(throw_if_falsy_func(TestBaseError))
            .group(2, within=timedelta(seconds=1))
            .flatten(),
            [1, 2],
            TestBaseError,
            [3, 4],
        ),
        (
            stream([1, 2, 3, 0, 4]).map(throw_if_falsy_func(TestBaseError)).buffer(1),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4]).map(throw_if_falsy_func(TestBaseError)).buffer(10),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        # asyncio.CancelledError from upstream, not the puller's stop: delivered as an error
        (
            stream([1, 2, 3, 0, 4])
            .map(async_throw_if_falsy_func(asyncio.CancelledError))
            .buffer(1),
            [1, 2, 3],
            asyncio.CancelledError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(async_throw_if_falsy_func(asyncio.CancelledError))
            .group(1, within=timedelta(seconds=1))
            .flatten(),
            [1, 2, 3],
            asyncio.CancelledError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(throw_if_falsy_func(TestBaseError))
            .catch(ValueError),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(throw_if_falsy_func(TestBaseError))
            .group(1)
            .flatten(),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4]).map(throw_if_falsy_func(TestBaseError)).skip(0),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4]).map(throw_if_falsy_func(TestBaseError)).take(10),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(throw_if_falsy_func(TestBaseError))
            .throttle(1, per=timedelta(microseconds=1)),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4]).map(throw_if_falsy_func(TestBaseError)).observe(),
            [1, 2, 3],
            TestBaseError,
            [4],
        ),
        (
            stream([1, 2, 3, 0, 4]).observe(
                every=1,
                do=lambda observation: throw_func(TestBaseError)(None)
                if observation.elements == 4
                else None,
            ),
            [1, 2, 3],
            TestBaseError,
            [0, 4],
        ),
        (
            stream([1, 2, 3, 0, 4])
            .map(slow_identity)
            .observe(
                every=timedelta(seconds=SLOW_IDENTITY_DURATION / 7),
                do=lambda observation: throw_func(TestBaseError)(None)
                if observation.elements == 3
                else None,
            ),
            [1, 2, 3],
            TestBaseError,
            [0, 4],
        ),
    ],
)
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_propagation_of_base_exceptions(
    itype: IterableType,
    s: stream[int],
    expected_yields: List[int],
    expected_error: Type[BaseException],
    expected_yields_after: List[int],
):
    it = aiter_or_iter(s, itype)
    for expected_yield in expected_yields:
        assert anext_or_next(it, itype) == expected_yield
    with pytest.raises(expected_error):
        anext_or_next(it, itype)
    # the iteration resumes after a base exception
    for expected_yield in expected_yields_after:
        assert anext_or_next(it, itype) == expected_yield
    with pytest.raises(stopiteration_type(itype)):
        anext_or_next(it, itype)


def test_async_callable_recognition() -> None:
    async def async_str(i: int) -> str:
        return str(i)

    class ToStrAsyncCallableClass:
        async def __call__(self, i: int) -> str:
            return str(i)

    class ToStrCallableClass:
        def __call__(self, i: int) -> str:
            return str(i)

    assert list(stream(range(3)).map(str)) == ["0", "1", "2"]
    assert list(stream(range(3)).map(lambda i: str(i))) == ["0", "1", "2"]
    assert list(stream(range(3)).map(ToStrCallableClass())) == ["0", "1", "2"]
    assert list(stream(range(3)).map(async_str)) == ["0", "1", "2"]
    assert list(stream(range(3)).map(ToStrAsyncCallableClass())) == ["0", "1", "2"]

    if sys.version_info >= (3, 12):
        from inspect import markcoroutinefunction

        def wrapped_async_str(i: int) -> Coroutine[Any, Any, str]:
            return async_str(i)

        marked_wrapped_async_str = markcoroutinefunction(wrapped_async_str)
        assert list(stream(range(3)).map(marked_wrapped_async_str)) == ["0", "1", "2"]


@pytest.mark.parametrize(
    "get_stream",
    (
        lambda fn: ints.map(fn, concurrency=2),
        lambda fn: ints.map(fn, concurrency=2).buffer(1),
        lambda fn: ints.map(lambda i: map(fn, (i,))).flatten(concurrency=2),
    ),
)
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_context_propagation_into_workers(
    itype: IterableType, get_stream: Callable[..., stream]
) -> None:
    context_var: ContextVar[str] = ContextVar("test_context_propagation_into_workers")
    context_var.set("var_value")
    assert alist_or_list(get_stream(context_var.get), itype) == ["var_value"] * N


def test_observe_context_propagation_into_workers() -> None:
    context_var: ContextVar[str] = ContextVar(
        "test_observe_context_propagation_into_workers"
    )
    context_var.set("var_value")
    src = range(4)
    observations: List[str] = []
    assert list(
        stream(src)
        .do(lambda _: time.sleep(0.01))
        .observe(
            every=timedelta(seconds=10),
            do=lambda obs: observations.append(context_var.get()),
        )
    ) == list(src)
    assert observations == ["var_value", "var_value"]
