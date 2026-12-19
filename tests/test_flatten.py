import asyncio
import time
import weakref
from collections import Counter, OrderedDict, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from typing import (
    AbstractSet,
    Any,
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Callable,
    Generator,
    ItemsView,
    Iterable,
    Iterator,
    KeysView,
    List,
    Mapping,
    MutableMapping,
    MutableSequence,
    MutableSet,
    Sequence,
    Set,
    Tuple,
    Union,
    ValuesView,
    cast,
)

import pytest

from streamable import stream
from tests.tools.error import TestBaseError, TestError, collecting_unretrievables
from tests.tools.func import (
    async_identity,
    audit_awaitable,
    identity,
)
from tests.tools.gc import find_object
from tests.tools.iter import (
    ITERABLE_TYPES,
    IterableType,
    RaisingOnAiterAsyncIterable,
    RaisingOnIterIterable,
    aclose_or_close,
    aiter_or_iter,
    alist_or_list,
    anext_or_next,
    stopiteration_type,
    to_aiter,
)
from tests.tools.loop import assert_only_current_task_is_alive, max_event_loop_stall
from tests.tools.skip import mark_refcounting_dependent, mark_timing_sensitive


def test_flatten_typing() -> None:
    class UserIterable:
        def __iter__(self) -> Iterator[int]:
            return iter([0])  # pragma: no cover

    class UserAsyncIterable:
        def __aiter__(self) -> AsyncIterator[int]:
            return to_aiter([0])  # pragma: no cover

    s: stream[int] = stream([[0]]).map(iter).flatten()
    s = stream([[0]]).map(list).flatten()
    s = stream([[0]]).map(set).flatten()
    s = stream([[0]]).map(tuple).flatten()
    s = stream(([0], [0])).flatten()
    s = stream([[0]]).map(lambda _: map(identity, _)).flatten()
    s = stream([[0]]).map(lambda _: filter(identity, _)).flatten()
    s = stream([[0]]).map(to_aiter).flatten()
    s = stream([{0: "a"}]).flatten()
    s = stream([defaultdict(str, {0: "a"})]).flatten()
    s = stream([OrderedDict({0: "a"})]).flatten()
    s = stream([Counter([0])]).flatten()
    s = stream([{0: "a"}.keys()]).flatten()
    s = stream([{"a": 0}.values()]).flatten()
    s = stream([deque([0])]).flatten()
    s = stream([frozenset([0])]).flatten()
    s = stream[MutableMapping[int, str]]([{0: "a"}]).flatten()
    s = stream[Mapping[int, str]]([{0: "a"}]).flatten()
    s = stream[KeysView[int]]([{0: "a"}.keys()]).flatten()
    s = stream[ValuesView[int]]([{"a": 0}.values()]).flatten()
    s = stream[MutableSet[int]]([{0}]).flatten()
    s = stream[AbstractSet[int]]([{0}]).flatten()
    s = stream[MutableSequence[int]]([[0]]).flatten()
    s = stream([UserIterable()]).flatten()
    s = stream([UserAsyncIterable()]).flatten()
    s = stream((range(1), range(1))).flatten()  # noqa: F841
    items: stream[Tuple[int, str]] = stream([{0: "a"}.items()]).flatten()
    items = stream[ItemsView[int, str]]([{0: "a"}.items()]).flatten()  # noqa: F841


@pytest.mark.parametrize(
    "itype, to_iter",
    [("sync", identity), ("async", identity), ("async", to_aiter)],
)
def test_flatten_without_concurrency(
    itype: IterableType, to_iter: Callable[[Any], Any]
) -> None:
    """Flatten with concurrency=1 should yield elements in order of nested for loop."""
    s = stream((range(3), range(3, 6), range(6, 9))).map(to_iter).flatten()
    assert alist_or_list(s, itype) == list(range(9))


@pytest.mark.parametrize(
    "itype, to_iter",
    [("sync", identity), ("async", identity), ("async", to_aiter)],
)
def test_flatten_with_concurrency(
    itype: IterableType,
    to_iter: Callable[[Iterable[int]], Union[Iterator[int], AsyncIterator[int]]],
) -> None:
    s = (
        stream(
            [
                range(4),  # 1st
                range(4, 5),  # 2nd
                range(5, 8),  # 3rd
                range(8, 10),  # 4th
            ]
        )
        .map(to_iter)
        .flatten(concurrency=2)
    )

    assert alist_or_list(s, itype) == [
        # the 2 iterables currently flattened are 1st and 2nd
        0,  # 1st elem from 1st iterable
        4,  # 1st elem from 2nd iterable
        1,  # 2nd elem from 1st iterable
        # the 2nd iterable exhausts, the 3rd will be enter the flattened next
        2,  # 3rd elem from 1st iterable
        5,  # 1st elem from 3rd iterable
        3,  # 4th elem from 1st iterable
        6,  # 2nd elem from 3rd iterable
        # the 1st iterable exhausts, the 4nd will be enter the flattened
        7,  # 3rd elem from 3rd iterable
        8,  # 1st elem from 4th iterable
        9,  # 2nd elem from 4th iterable
    ]


@pytest.mark.parametrize(
    "itype, to_iter",
    [
        ("sync", stream.__iter__),
        ("async", stream.__iter__),
        ("async", stream.__aiter__),
    ],
)
def test_flatten_with_concurrency_as_completed(
    itype: IterableType,
    to_iter: Callable[[Iterable[float]], Union[Iterator[float], AsyncIterator[float]]],
) -> None:
    s = (
        stream(
            [
                [0, 0.1, 1.1],
                [1, 0.5],
            ]
        )
        .map(stream)
        .map(lambda s: s.do(asyncio.sleep if itype == "async" else time.sleep))
        .map(to_iter)
        .flatten(concurrency=2, as_completed=True)
    )

    assert alist_or_list(s, itype) == [0, 0.1, 1, 1.1, 0.5]


@pytest.mark.parametrize("concurrency", (1, 2))
@pytest.mark.parametrize(
    "itype, to_iter",
    [("sync", identity), ("async", identity), ("async", to_aiter)],
)
@pytest.mark.parametrize("as_completed", [False, True])
def test_flatten_with_exceptions(
    concurrency: int,
    itype: IterableType,
    to_iter: Callable[[Any], Any],
    as_completed: bool,
) -> None:
    """Flatten should be resilient to exceptions raised upstream or by `next(elem)`."""
    value_errors: List[Exception] = []
    type_errors: List[Exception] = []
    test_errors: List[Exception] = []
    # '0' will lead to `TypeError`s when flatten gets next inner iterable
    # RaisingOnIterIterable/RaisingOnAiterAsyncIterable will lead to `TestError`s when flatten gets iterator from next inner iterable
    # '-' will lead to `ValueError`s when flatten calls next on element
    elems = cast(
        Tuple[str, ...],
        (
            "0-1",
            "234",
            "",
            "",
            "---",
            "---",
            RaisingOnIterIterable(),
            0,
            "5--",
            RaisingOnAiterAsyncIterable(),
        ),
    )
    s = (
        stream(elems)
        .map(lambda chars: to_iter(map(int, chars)) if type(chars) is str else chars)
        .flatten(concurrency=concurrency, as_completed=as_completed)
        .catch(ValueError, do=value_errors.append)
        .catch(TypeError, do=type_errors.append)
        .catch(TestError, do=test_errors.append)
    )
    if concurrency == 1:
        assert alist_or_list(s, itype) == list(range(6))
    elif as_completed:
        assert set(alist_or_list(s, itype)) == set(range(6))
    else:
        it = aiter_or_iter(s, itype)
        for (
            expected_next_elem,
            expected_n_value_errors,
            expected_n_type_errors,
            expected_n_test_errors,
        ) in (
            (0, 0, 0, 0),
            (2, 0, 0, 0),
            (3, 1, 0, 0),
            (1, 1, 0, 0),
            (4, 1, 0, 0),
            (5, 7, 1, 1),
        ):
            assert (
                anext_or_next(it, itype) == expected_next_elem
                and len(value_errors) == expected_n_value_errors
                and len(type_errors) == expected_n_type_errors
                and len(test_errors) == expected_n_test_errors
            )
        with pytest.raises(stopiteration_type(itype)):
            anext_or_next(it, itype)
    assert len(value_errors) == "".join(e for e in elems if type(e) is str).count("-")
    assert len(type_errors) == len(
        [c for c in elems if not isinstance(c, (Iterable, AsyncIterable))]
    )
    assert len(test_errors) == sum(
        1
        for c in elems
        if isinstance(c, (RaisingOnIterIterable, RaisingOnAiterAsyncIterable))
    )


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
@pytest.mark.parametrize("as_completed", [False, True])
def test_flatten_concurrent_aclose_with_upstream_errors_in_flight(
    itype: IterableType,
    as_completed: bool,
) -> None:
    src = cast(List[List[int]], [[0, 2], [1, 3], 0, 0])
    s = stream(src).map(iter).flatten(concurrency=3, as_completed=as_completed)
    it = aiter_or_iter(s, itype)
    assert anext_or_next(it, itype) == 0
    aclose_or_close(it, itype)


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
@pytest.mark.parametrize("concurrency", (1, 2))
@pytest.mark.parametrize("as_completed", [False, True])
def test_flatten_on_non_iterable(
    itype: IterableType, concurrency: int, as_completed: bool
) -> None:
    s = stream([1, [1]]).flatten(concurrency=concurrency, as_completed=as_completed)  # type: ignore
    it = aiter_or_iter(s, itype)
    with pytest.raises(TypeError, match="flatten expects iterables but got: 1"):
        anext_or_next(it, itype)
    assert anext_or_next(it, itype) == 1


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
@pytest.mark.parametrize(
    "concurrency, expected", [(1, [0, 1, 0, 1]), (2, [0, 0, 1, 1])]
)
@pytest.mark.parametrize(
    "to_inner", [to_aiter, lambda elems: stream(elems).map(async_identity)]
)
@pytest.mark.parametrize("as_completed, collect", [(False, list), (True, Counter)])
def test_flatten_async_inner_iterables(
    itype: IterableType,
    concurrency: int,
    expected: List[int],
    to_inner: Callable[[List[int]], Any],
    as_completed: bool,
    collect: Callable[[Iterable[int]], Sequence[int]],
) -> None:
    s = stream([to_inner([0, 1]), to_inner([0, 1])]).flatten(
        concurrency=concurrency, as_completed=as_completed
    )
    assert collect(alist_or_list(s, itype)) == collect(expected)


@pytest.mark.parametrize(
    "operate", [identity, lambda s: s + [], lambda s: stream([s]).flatten()]
)
@pytest.mark.parametrize("as_completed, collect", [(False, list), (True, Counter)])
def test_flatten_concurrently_many_inner_streams_involving_async(
    operate: Callable[[stream], stream],
    as_completed: bool,
    collect: Callable[[Iterable[int]], Sequence[int]],
) -> None:
    ints = range(10)
    inner = operate(stream(ints).map(async_identity))
    num_inner_iters = 8
    src = [inner] * num_inner_iters
    # enough concurrency for errors to be raised if the same loop was run from multiple threads
    concurrency = 4
    for _ in range(10):
        assert collect(
            stream(src).flatten(concurrency=concurrency, as_completed=as_completed)
        ) == collect(
            i
            for _ in range(num_inner_iters // concurrency)
            for i in ints
            for _ in range(concurrency)
        )


@pytest.mark.asyncio
async def test_flatten_async_inner_iter_during_sync_iteration_in_running_loop() -> None:
    with pytest.raises(
        RuntimeError, match="event loop already running: do an async iteration instead"
    ):
        next(iter(stream([to_aiter([0])]).flatten()))


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
@pytest.mark.parametrize("as_completed, collect", [(False, list), (True, Counter)])
def test_flatten_provided_executor(
    itype: IterableType,
    as_completed: bool,
    collect: Callable[[Iterable[int]], Sequence[int]],
) -> None:
    with ThreadPoolExecutor(2) as executor:
        s = stream([[0, 2, 4], [1, 3, 5], [6, 7, 8]]).flatten(
            concurrency=executor, as_completed=as_completed
        )
        it = aiter_or_iter(s, itype)
        assert collect(alist_or_list(it, itype)) == collect(range(9))
        aclose_or_close(it, itype)
        assert not executor._shutdown


@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.asyncio
async def test_flatten_close_leaves_no_unretrieved_errors(
    as_completed: bool,
) -> None:
    with collecting_unretrievables() as unretrieved_errors:
        it = (
            stream([range(4), stream("-").map(int), map(int, "-")])
            .flatten(concurrency=3, as_completed=as_completed)
            .__aiter__()
        )
        assert await it.__anext__() == 0
        await asyncio.sleep(0)
        await it.aclose()
        del it
        # there will be no "exception was never retrieved" warning
        assert not unretrieved_errors


SLOW = 0.2


@mark_timing_sensitive
@pytest.mark.asyncio
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("to_inner", [identity, to_aiter])
async def test_flatten_async_yields_ready_elem_while_upstream_is_slow(
    as_completed: bool,
    to_inner: Callable[[List[int]], Any],
) -> None:
    async def upstream() -> AsyncGenerator[Any, None]:
        yield to_inner([0, 1])
        await asyncio.sleep(SLOW)
        yield to_inner([2])

    it = (
        stream(upstream()).flatten(concurrency=2, as_completed=as_completed).__aiter__()
    )
    first = await audit_awaitable(it.__anext__())
    assert first.result == 0
    assert first.duration < SLOW / 10
    second = await audit_awaitable(it.__anext__())
    assert second.result == 1
    assert second.duration < SLOW / 10
    assert await it.__anext__() == 2
    with pytest.raises(StopAsyncIteration):
        await it.__anext__()
    assert_only_current_task_is_alive()


@mark_timing_sensitive
@pytest.mark.asyncio
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("to_inner", [identity, to_aiter])
async def test_flatten_async_overlaps_upstream_pull_with_client_work(
    as_completed: bool,
    to_inner: Callable[[List[int]], Any],
) -> None:
    n = 4

    async def upstream() -> AsyncGenerator[Any, None]:
        for i in range(n):
            await asyncio.sleep(SLOW)
            yield to_inner([i])

    start = time.perf_counter()
    results: List[int] = []
    async for elem in stream(upstream()).flatten(
        concurrency=2, as_completed=as_completed
    ):
        results.append(elem)
        await asyncio.sleep(SLOW)
    elapsed = time.perf_counter() - start
    assert sorted(results) == list(range(n))
    assert elapsed < (n + 2) * SLOW
    assert_only_current_task_is_alive()


@pytest.mark.asyncio
@pytest.mark.parametrize("to_inner", [identity, to_aiter])
async def test_flatten_async_uses_single_feeder_task(
    to_inner: Callable[[List[int]], Any],
) -> None:
    concurrency = 2
    client_task = asyncio.current_task()
    upstream_tasks: Set["asyncio.Task[Any]"] = set()
    max_other_tasks = 0

    async def upstream() -> AsyncGenerator[Any, None]:
        nonlocal max_other_tasks
        for i in range(10):
            current = asyncio.current_task()
            assert current is not None
            upstream_tasks.add(current)
            other_tasks = {t for t in asyncio.all_tasks() if t is not client_task}
            max_other_tasks = max(max_other_tasks, len(other_tasks))
            yield to_inner([i])
            await asyncio.sleep(0)

    results = [
        elem async for elem in stream(upstream()).flatten(concurrency=concurrency)
    ]
    assert results == list(range(10))
    assert len(upstream_tasks) == 1
    assert client_task not in upstream_tasks
    expected_max = 1 if to_inner is identity else 1 + concurrency
    assert max_other_tasks <= expected_max
    assert_only_current_task_is_alive()


def _make_sync_gen(value: int) -> Generator[int, None, None]:
    yield value


async def _make_async_gen(value: int) -> AsyncGenerator[int, None]:
    yield value


@mark_refcounting_dependent
@pytest.mark.asyncio
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("to_inner", [identity, to_aiter])
@pytest.mark.parametrize("concurrency", [2, 3])
async def test_flatten_async_read_ahead_bound(
    as_completed: bool,
    to_inner: Callable[[List[int]], Any],
    concurrency: int,
) -> None:
    total = concurrency + 3
    opened = 0
    inner_refs: List["weakref.ReferenceType[Any]"] = []
    make_inner: Callable[[int], Any] = (
        _make_sync_gen if to_inner is identity else _make_async_gen
    )

    def open_inner(i: int) -> Any:
        nonlocal opened
        opened += 1
        gen = make_inner(i)
        inner_refs.append(weakref.ref(gen))
        return gen

    async def upstream() -> AsyncGenerator[Any, None]:
        for i in range(total):
            yield open_inner(i)

    ag = upstream()
    it = (
        stream(ag)
        .flatten(concurrency=concurrency, as_completed=as_completed)
        .__aiter__()
    )
    results: List[int] = []
    for step in range(total):
        results.append(await it.__anext__())
        alive = sum(ref() is not None for ref in inner_refs)
        exhausted = sum(ref() is None for ref in inner_refs)
        assert alive <= concurrency
        assert opened == min(total, concurrency + exhausted)
        if not as_completed and step < concurrency:
            assert opened == concurrency
    assert sorted(results) == list(range(total))
    with pytest.raises(StopAsyncIteration):
        await it.__anext__()
    await ag.aclose()
    assert_only_current_task_is_alive()


@pytest.mark.asyncio
async def test_flatten_async_waiting_costs_no_cpu() -> None:
    async def upstream() -> AsyncGenerator[List[int], None]:
        await asyncio.sleep(SLOW * 3)
        yield [0]

    it = stream(upstream()).flatten(concurrency=2).__aiter__()
    cpu_before = time.process_time()
    assert await it.__anext__() == 0
    cpu_delta = time.process_time() - cpu_before
    assert cpu_delta < SLOW / 2
    with pytest.raises(StopAsyncIteration):
        await it.__anext__()
    assert_only_current_task_is_alive()


def _make_multi_sync_gen() -> Generator[int, None, None]:
    yield 0
    yield 1
    yield 2


async def _make_multi_async_gen() -> AsyncGenerator[int, None]:
    yield 0
    yield 1
    yield 2


@mark_refcounting_dependent
@pytest.mark.asyncio
@pytest.mark.parametrize("as_completed", [False, True])
@pytest.mark.parametrize("to_inner", [identity, to_aiter])
@pytest.mark.parametrize("pull_first", [False, True])
async def test_flatten_async_dropped_iterator_stops_feeder_and_releases_inners(
    as_completed: bool,
    to_inner: Callable[[List[int]], Any],
    pull_first: bool,
) -> None:
    inner_refs: List["weakref.ReferenceType[Any]"] = []
    make_inner: Callable[[], Any] = (
        _make_multi_sync_gen if to_inner is identity else _make_multi_async_gen
    )

    class InnerProducingAsyncIterator:
        def __aiter__(self) -> "InnerProducingAsyncIterator":
            return self

        async def __anext__(self) -> Any:
            gen = make_inner()
            inner_refs.append(weakref.ref(gen))
            return gen

    src = InnerProducingAsyncIterator()
    src_ref = weakref.ref(src)
    it = stream(src).flatten(concurrency=2, as_completed=as_completed).__aiter__()
    it_id = id(it)
    it_type = type(it)
    del src
    if pull_first:
        assert await it.__anext__() == 0
        # let any background worker finish so only the deque references the inner iterators
        await asyncio.sleep(0.05)
        assert any(ref() is not None for ref in inner_refs)
    del it
    # inner iterators must be released immediately on drop, before the feeder finishes cancelling
    assert all(ref() is None for ref in inner_refs)
    await asyncio.sleep(SLOW / 5)
    assert src_ref() is None
    assert find_object(it_id, it_type) is None
    assert_only_current_task_is_alive()


@pytest.mark.asyncio
async def test_flatten_async_upstream_error_and_base_exception_slot_accounting() -> (
    None
):
    # 1. Upstream Exceptions (TestError, TypeError) free slots lazily at the next __anext__()
    exc_pulls = 0

    class ExcUpstreamAsyncIterator:
        def __aiter__(self) -> "ExcUpstreamAsyncIterator":
            return self

        async def __anext__(self) -> Any:
            nonlocal exc_pulls
            current = exc_pulls
            exc_pulls += 1
            if current == 0:
                raise TestError()
            if current == 1:
                return [0]
            if current == 2:
                return 0
            if current == 3:
                return [1]
            raise StopAsyncIteration

    it = stream(ExcUpstreamAsyncIterator()).flatten(concurrency=2).__aiter__()
    with pytest.raises(TestError):
        await it.__anext__()
    await asyncio.sleep(0)
    assert exc_pulls == 2
    assert await it.__anext__() == 0
    assert exc_pulls == 3
    with pytest.raises(TypeError, match="flatten expects iterables but got: 0"):
        await it.__anext__()
    await asyncio.sleep(0)
    assert exc_pulls == 3
    assert await it.__anext__() == 1
    with pytest.raises(StopAsyncIteration):
        await it.__anext__()
    assert_only_current_task_is_alive()

    # 2. Bug 1: Upstream synchronously raising TestBaseError does not hang/spin, stays bounded,
    #    and leaks no slots (tested with concurrency=2 and ThreadPoolExecutor(1)).
    for concurrency_arg, max_room, base_errors, offset in (
        (2, 2, 3, 10),
        (ThreadPoolExecutor(1), 1, 2, 20),
    ):
        base_pulls = 0

        class BaseErrorUpstreamAsyncIterator:
            def __aiter__(self) -> "BaseErrorUpstreamAsyncIterator":
                return self

            async def __anext__(self) -> Any:
                nonlocal base_pulls
                current = base_pulls
                base_pulls += 1
                if current < base_errors:
                    raise TestBaseError()
                if current == base_errors:
                    return [offset]
                if current == base_errors + 1:
                    return [offset + 1]
                raise StopAsyncIteration

        try:
            it_base = (
                stream(BaseErrorUpstreamAsyncIterator())
                .flatten(concurrency=concurrency_arg)
                .__aiter__()
            )

            async def pull_base_error() -> None:
                with pytest.raises(TestBaseError):
                    await it_base.__anext__()

            stall = await max_event_loop_stall(
                asyncio.wait_for(pull_base_error(), timeout=1.0)
            )
            assert stall < SLOW
            assert base_pulls <= max_room
            for _ in range(base_errors - 1):
                with pytest.raises(TestBaseError):
                    await asyncio.wait_for(it_base.__anext__(), timeout=1.0)
            assert await asyncio.wait_for(it_base.__anext__(), timeout=1.0) == offset
            assert (
                await asyncio.wait_for(it_base.__anext__(), timeout=1.0) == offset + 1
            )
            with pytest.raises(StopAsyncIteration):
                await it_base.__anext__()
        finally:
            if isinstance(concurrency_arg, ThreadPoolExecutor):
                concurrency_arg.shutdown(wait=True)
    assert_only_current_task_is_alive()

    # 3. Upstream raising asyncio.CancelledError delivers it, then continues
    cancel_step = 0

    class CancellingUpstreamAsyncIterator:
        def __aiter__(self) -> "CancellingUpstreamAsyncIterator":
            return self

        async def __anext__(self) -> Any:
            nonlocal cancel_step
            current = cancel_step
            cancel_step += 1
            if current == 0:
                return [0]
            if current == 1:
                raise asyncio.CancelledError()
            if current == 2:
                return [1]
            raise StopAsyncIteration

    it_cancel = (
        stream(CancellingUpstreamAsyncIterator()).flatten(concurrency=2).__aiter__()
    )
    with pytest.raises(asyncio.CancelledError):
        await it_cancel.__anext__()
    assert await it_cancel.__anext__() == 0
    assert await it_cancel.__anext__() == 1
    with pytest.raises(StopAsyncIteration):
        await it_cancel.__anext__()
    assert_only_current_task_is_alive()


@mark_refcounting_dependent
@pytest.mark.asyncio
@pytest.mark.parametrize("to_inner", [identity, to_aiter])
async def test_flatten_async_drop_same_tick_as_upstream_resolve(
    to_inner: Callable[[List[int]], Any],
) -> None:
    gate: "asyncio.Future[Any]" = asyncio.get_running_loop().create_future()
    waiting = asyncio.Event()
    iterated = False

    class TrackingSyncIterable:
        def __iter__(self) -> Iterator[int]:
            nonlocal iterated
            iterated = True
            return iter([1])

    class TrackingAsyncIterable:
        def __aiter__(self) -> AsyncIterator[int]:
            nonlocal iterated
            iterated = True
            return to_aiter([1])

    tracking: Any = (
        TrackingSyncIterable() if to_inner is identity else TrackingAsyncIterable()
    )

    async def gated_upstream() -> AsyncGenerator[Any, None]:
        yield to_inner([0])
        waiting.set()
        yield await gate

    ag = gated_upstream()
    it = stream(ag).flatten(concurrency=2).__aiter__()
    assert await it.__anext__() == 0
    await waiting.wait()
    gate.set_result(tracking)
    del it
    await asyncio.sleep(0)
    assert not iterated
    await ag.aclose()
    assert_only_current_task_is_alive()
