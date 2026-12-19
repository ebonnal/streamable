import asyncio
import sys
import time
import weakref
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from pickle import PickleError
from typing import (
    Any,
    AsyncGenerator,
    Callable,
    Iterable,
    List,
    Set,
    Union,
)

import pytest

from streamable import stream
from tests.tools.error import TestBaseError, TestError
from tests.tools.func import (
    async_identity,
    async_identity_sleep,
    async_inverse_sleep,
    async_randomly_slowed,
    async_square,
    audit_awaitable,
    identity,
    identity_sleep,
    inverse,
    inverse_sleep,
    randomly_slowed,
    square,
)
from tests.tools.gc import find_object
from tests.tools.iter import (
    ITERABLE_TYPES,
    IterableType,
    aiter_or_iter,
    alist_or_list,
    anext_or_next,
)
from tests.tools.loop import assert_only_current_task_is_alive
from tests.tools.skip import mark_refcounting_dependent, mark_timing_sensitive
from tests.tools.source import INTEGERS, N, ints


def test_map_async_func_with_executor():
    with pytest.raises(
        TypeError,
        match="`concurrency` must be an int when `into` is an async callable but got",
    ):
        ints.map(async_identity, concurrency=ThreadPoolExecutor(2))


@pytest.mark.parametrize("concurrency", [1, 2, N * 2])
@pytest.mark.parametrize(
    "randomly_slowed_square",
    [randomly_slowed(square), async_randomly_slowed(async_square)],
)
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_map_preserves_order(
    concurrency: int,
    itype: IterableType,
    randomly_slowed_square: Callable[..., Any],
) -> None:
    s = ints.map(randomly_slowed_square, concurrency=concurrency)
    assert alist_or_list(s, itype) == list(map(square, INTEGERS))


@pytest.mark.parametrize("as_completed, order", [(False, identity), (True, sorted)])
@pytest.mark.parametrize(
    "identity_sleep, concurrency",
    [
        (identity_sleep, 2),
        (identity_sleep, ProcessPoolExecutor(2)),
        (async_identity_sleep, 2),
    ],
)
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_map_concurrency_ordering(
    as_completed: bool,
    concurrency: Union[int, Executor],
    identity_sleep: Callable[..., Any],
    order: Callable[[Iterable], Iterable],
    itype: IterableType,
) -> None:
    sleeps = [0.01, 1, 0.5]
    s = stream(sleeps).map(
        identity_sleep, concurrency=concurrency, as_completed=as_completed
    )
    assert alist_or_list(s, itype) == list(order(sleeps))


@mark_timing_sensitive
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("concurrency", [1, 2, 3])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_map_process_concurrency_partial_iteration(
    as_completed: bool,
    concurrency: int,
    itype: IterableType,
) -> None:
    """
    Process-based concurrency should exit properly even if the stream is not exhausted.
    Pending tasks should run until completion before exiting the executor context.
    """
    sleeps = list(range(1, 10))
    start = time.perf_counter()
    with ProcessPoolExecutor(max_workers=concurrency) as processes:
        s = stream(sleeps).do(
            time.sleep, concurrency=processes, as_completed=as_completed
        )
        it = aiter_or_iter(s, itype)
        # this will start the execution of `concurrency` sleeps (`sleeps[:concurrency]``)
        assert anext_or_next(it, itype) == sleeps[0]
        assert time.perf_counter() - start == pytest.approx(1, rel=0.25)
        # now that the first sleep is done, the last one can start (`sleeps[concurrency]`)
        # we exit the context manager only when all pending tasks are completed.
    assert time.perf_counter() - start == pytest.approx(
        sleeps[0] + sleeps[concurrency], rel=0.2
    )


@pytest.mark.skipif(sys.version_info < (3, 9), reason="Requires Python 3.9+")
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_process_concurrency_raises_on_unserializable_functions(
    itype: IterableType,
) -> None:
    def local_identity(x):
        return x  # pragma: no cover

    with ProcessPoolExecutor(max_workers=2) as processes:
        for f in [lambda x: x, local_identity]:
            with pytest.raises((AttributeError, PickleError), match="<locals>"):
                alist_or_list(ints.map(f, concurrency=processes), itype)


@pytest.mark.parametrize(
    "concurrent, as_completed, expected_results",
    (
        (False, False, [float("inf"), 1.0, float("inf"), 0.5, float("inf")]),
        (True, False, [float("inf"), 1.0, float("inf"), 0.5, float("inf")]),
        (True, True, [float("inf"), float("inf"), float("inf"), 0.5, 1.0]),
    ),
)
@pytest.mark.parametrize("identity_sleep", [identity_sleep, async_identity_sleep])
@pytest.mark.parametrize("inverse_sleep", [inverse_sleep, async_inverse_sleep])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_map_with_errors(
    itype: IterableType,
    concurrent: bool,
    as_completed: bool,
    expected_results: List[float],
    identity_sleep: Callable[..., Any],
    inverse_sleep: Callable[..., Any],
) -> None:
    """Map should be resilient to errors happening upstream or in the transformation function itself."""
    # upstream errors
    concurrency = 2 if concurrent else 1
    s = (
        stream([0, 1, 0, 2, 0])
        .map(inverse)
        .map(identity_sleep, concurrency=concurrency, as_completed=as_completed)
        .catch(ZeroDivisionError, replace=lambda e: float("inf"))
    )
    assert alist_or_list(s, itype) == expected_results

    # map errors
    if concurrent:
        # when the error is upstream, it virtually increases the concurrency by 1
        # adds 1 to the concurrency to get the same behavior as when the error is in the transform function
        concurrency += 1
    s = (
        stream([0, 1, 0, 2, 0])
        .map(inverse_sleep, concurrency=concurrency, as_completed=as_completed)
        .catch(ZeroDivisionError, replace=lambda e: float("inf"))
    )
    assert alist_or_list(s, itype) == expected_results


@pytest.mark.parametrize("concurrency, pulled_elements", [(1, 1), (2, 3)])
@pytest.mark.parametrize("identity", [identity, async_identity])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_map_concurrent_buffersize(
    itype: IterableType,
    concurrency: int,
    pulled_elements: int,
    identity: Callable[..., Any],
) -> None:
    """
    Non concurrent map only pulls 1 element at a time,
    Concurrent map pulls `concurrency + 1` elements.
    """
    src = iter(range(10))
    s = stream(src).map(identity, concurrency=concurrency)
    it = aiter_or_iter(s, itype)
    assert anext_or_next(it, itype) == 0
    assert next(src) == pulled_elements


SLOW = 0.2


@mark_timing_sensitive
@pytest.mark.asyncio
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("into", [async_identity, identity])
async def test_map_async_yields_done_result_while_upstream_is_slow(
    as_completed: bool,
    into: Callable[[int], Any],
) -> None:
    async def upstream() -> AsyncGenerator[int, None]:
        yield 0
        await asyncio.sleep(SLOW)
        yield 1

    it = (
        stream(upstream())
        .map(into, concurrency=2, as_completed=as_completed)
        .__aiter__()
    )
    audit = await audit_awaitable(it.__anext__())
    assert audit.result == 0
    assert audit.duration < SLOW / 10
    assert await it.__anext__() == 1
    with pytest.raises(StopAsyncIteration):
        await it.__anext__()
    assert_only_current_task_is_alive()


@mark_timing_sensitive
@pytest.mark.asyncio
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("into", [async_identity, identity])
async def test_map_async_overlaps_upstream_pull_with_client_work(
    as_completed: bool,
    into: Callable[[int], Any],
) -> None:
    n = 4

    async def upstream() -> AsyncGenerator[int, None]:
        for i in range(n):
            await asyncio.sleep(SLOW)
            yield i

    start = time.perf_counter()
    results: List[int] = []
    async for elem in stream(upstream()).map(
        into, concurrency=2, as_completed=as_completed
    ):
        results.append(elem)
        await asyncio.sleep(SLOW)
    elapsed = time.perf_counter() - start
    assert sorted(results) == list(range(n))
    assert elapsed < (n + 2) * SLOW
    assert_only_current_task_is_alive()


@pytest.mark.asyncio
@pytest.mark.parametrize("into", [async_identity, identity])
async def test_map_async_uses_single_feeder_task(
    into: Callable[[int], Any],
) -> None:
    concurrency = 2
    client_task = asyncio.current_task()
    upstream_tasks: Set["asyncio.Task[Any]"] = set()
    max_other_tasks = 0

    async def upstream() -> AsyncGenerator[int, None]:
        nonlocal max_other_tasks
        for i in range(20):
            current = asyncio.current_task()
            assert current is not None
            upstream_tasks.add(current)
            other_tasks = {t for t in asyncio.all_tasks() if t is not client_task}
            max_other_tasks = max(max_other_tasks, len(other_tasks))
            yield i
            await asyncio.sleep(0)

    results = [
        elem async for elem in stream(upstream()).map(into, concurrency=concurrency)
    ]
    assert results == list(range(20))
    assert len(upstream_tasks) == 1
    assert client_task not in upstream_tasks
    expected_max = 1 if into is identity else 1 + concurrency + 1
    assert max_other_tasks <= expected_max
    assert_only_current_task_is_alive()


@pytest.mark.asyncio
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("into", [async_identity, identity])
@pytest.mark.parametrize("concurrency", [2, 3])
async def test_map_async_read_ahead_bound(
    as_completed: bool,
    into: Callable[[int], Any],
    concurrency: int,
) -> None:
    pulls = 0

    async def upstream() -> AsyncGenerator[int, None]:
        nonlocal pulls
        while True:
            i = pulls
            pulls += 1
            yield i

    ag = upstream()
    it = (
        stream(ag)
        .map(into, concurrency=concurrency, as_completed=as_completed)
        .__aiter__()
    )
    await it.__anext__()
    await asyncio.sleep(0)
    assert pulls == concurrency + 1
    await it.__anext__()
    await asyncio.sleep(0)
    assert pulls == concurrency + 2
    await it.aclose()
    await ag.aclose()
    assert_only_current_task_is_alive()


@pytest.mark.asyncio
async def test_map_async_waiting_costs_no_cpu() -> None:
    async def upstream() -> AsyncGenerator[int, None]:
        await asyncio.sleep(SLOW * 3)
        yield 0

    it = stream(upstream()).map(async_identity, concurrency=2).__aiter__()
    cpu_before = time.process_time()
    assert await it.__anext__() == 0
    cpu_delta = time.process_time() - cpu_before
    assert cpu_delta < SLOW / 2
    with pytest.raises(StopAsyncIteration):
        await it.__anext__()
    assert_only_current_task_is_alive()


@mark_refcounting_dependent
@pytest.mark.asyncio
@pytest.mark.parametrize("into", [async_identity, identity])
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("pull_first", [False, True])
async def test_map_async_dropped_iterator_stops_feeder(
    into: Callable[[int], Any],
    as_completed: bool,
    pull_first: bool,
) -> None:
    class InfiniteAsyncIterator:
        def __init__(self) -> None:
            self.i = 0

        def __aiter__(self) -> "InfiniteAsyncIterator":
            return self

        async def __anext__(self) -> int:
            val = self.i
            self.i += 1
            await asyncio.sleep(0)
            return val

    src = InfiniteAsyncIterator()
    src_ref = weakref.ref(src)
    it = stream(src).map(into, concurrency=2, as_completed=as_completed).__aiter__()
    it_id = id(it)
    it_type = type(it)
    del src
    if pull_first:
        assert await it.__anext__() == 0
    del it
    await asyncio.sleep(SLOW / 5)
    assert src_ref() is None
    assert find_object(it_id, it_type) is None
    assert_only_current_task_is_alive()


@pytest.mark.asyncio
async def test_map_async_upstream_base_exception_and_single_worker_executor() -> None:
    # 1. Upstream raising asyncio.CancelledError delivers it, then continues
    cancel_step = 0

    class CancellingAsyncIterator:
        def __aiter__(self) -> "CancellingAsyncIterator":
            return self

        async def __anext__(self) -> int:
            nonlocal cancel_step
            current = cancel_step
            cancel_step += 1
            if current == 0:
                return 0
            if current == 1:
                raise asyncio.CancelledError()
            if current == 2:
                return 1
            raise StopAsyncIteration

    it = (
        stream(CancellingAsyncIterator()).map(async_identity, concurrency=2).__aiter__()
    )
    with pytest.raises(asyncio.CancelledError):
        await it.__anext__()
    assert await it.__anext__() == 0
    assert await it.__anext__() == 1
    with pytest.raises(StopAsyncIteration):
        await it.__anext__()
    assert_only_current_task_is_alive()

    # 2. ThreadPoolExecutor(1) with upstream raising TestBaseError and TestError
    step = 0

    class RaisingAsyncIterator:
        def __aiter__(self) -> "RaisingAsyncIterator":
            return self

        async def __anext__(self) -> int:
            nonlocal step
            current = step
            step += 1
            if current == 0:
                return 0
            if current == 1:
                raise TestBaseError()
            if current == 2:
                raise TestError()
            if current in (3, 4):
                return current - 2
            raise StopAsyncIteration

    with ThreadPoolExecutor(1) as executor:
        it2 = (
            stream(RaisingAsyncIterator())
            .map(identity, concurrency=executor)
            .__aiter__()
        )
        with pytest.raises(TestBaseError):
            await it2.__anext__()
        assert await it2.__anext__() == 0
        with pytest.raises(TestError):
            await it2.__anext__()
        assert await it2.__anext__() == 1
        assert await it2.__anext__() == 2
        with pytest.raises(StopAsyncIteration):
            await it2.__anext__()
    assert_only_current_task_is_alive()


@mark_refcounting_dependent
@pytest.mark.asyncio
async def test_map_async_dropped_same_tick_as_upstream_resolve_does_not_launch() -> (
    None
):
    gate: "asyncio.Future[int]" = asyncio.get_running_loop().create_future()
    waiting = asyncio.Event()
    launched: List[int] = []

    async def gated_upstream() -> AsyncGenerator[int, None]:
        yield 0
        waiting.set()
        yield await gate

    async def record(x: int) -> int:
        launched.append(x)
        return x

    ag = gated_upstream()
    it = stream(ag).map(record, concurrency=2).__aiter__()
    assert await it.__anext__() == 0
    await waiting.wait()
    gate.set_result(1)
    del it
    await asyncio.sleep(0)
    assert launched == [0]
    await ag.aclose()
    assert_only_current_task_is_alive()
