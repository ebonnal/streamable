import asyncio
import datetime
import time
from typing import (
    Any,
    AsyncIterator,
    Callable,
    Iterable,
    Iterator,
    List,
    NamedTuple,
    Union,
)

import pytest

from streamable import stream
from streamable._async._concurrent import EveryIntervalObserveAsyncIterator
from streamable._tools._func import asyncify
from streamable._tools._observation import Observation
from tests.tools.error import TestBaseError, TestError
from tests.tools.func import (
    SLOW_IDENTITY_DURATION,
    async_inverse,
    async_slow_identity,
    audit_awaitable,
    identity,
    inverse,
    nothing,
    slow_identity,
    throw_func,
)
from tests.tools.iter import (
    ITERABLE_TYPES,
    IterableType,
    aclose_or_close,
    aiter_or_iter,
    alist_or_list,
    anext_or_next,
    asleep_or_sleep,
    stopiteration_type,
)
from tests.tools.monitor import MonitoredIntIterable
from tests.tools.skip import mark_refcounting_dependent, mark_timing_sensitive
from tests.tools.source import ints


class Counts(NamedTuple):
    """Represents a log entry from observe."""

    errors: int
    elements: int

    @staticmethod
    def from_observation(observation: Observation) -> "Counts":
        return Counts(
            errors=observation.errors,
            elements=observation.elements,
        )


THROTTLE_PER = datetime.timedelta(seconds=0.1)


def to_inverses(
    chars: Iterable[str],
    logs: List[Counts] = [],
    every: Union[None, int, datetime.timedelta] = None,
) -> stream[float]:
    """
    Convert characters to integers, inverse, throttle and observe them.
    The potential `ValueError`s (`int("-")`) are observed and caught.
    The potential `ZeroDivisionError`s (`inverse(0)`) are observed but not caught.
    """

    def do(obs: Observation) -> None:
        logs.append(Counts.from_observation(obs))

    return (
        stream(chars)
        .map(int)
        .map(inverse)
        .throttle(1, per=THROTTLE_PER)
        .observe("inverses", every=every, do=do)
        .catch(ValueError)
    )


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_yields_upstream_elements(itype: IterableType) -> None:
    s = to_inverses("12---3456----7")
    assert alist_or_list(s, itype) == [1 / i for i in range(1, 8)]


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_empty_stream(itype: IterableType) -> None:
    logs: List[Counts] = []

    assert alist_or_list(to_inverses("", logs), itype) == []
    assert logs == [Counts(errors=0, elements=0)]


@pytest.mark.parametrize("every", [None, 2, datetime.timedelta(days=1)])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_reraises(
    itype: IterableType, every: Union[None, int, datetime.timedelta]
) -> None:
    it = aiter_or_iter(to_inverses("10", every=every), itype)
    assert anext_or_next(it, itype) == 1
    with pytest.raises(ZeroDivisionError):
        anext_or_next(it, itype)


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_none_with_catch(itype: IterableType) -> None:
    """Observe when error or element counts reach a power of 2"""
    logs: List[Counts] = []
    s = to_inverses("12---3456----07", logs).catch(ZeroDivisionError)
    alist_or_list(s, itype)
    assert logs == [
        Counts(errors=0, elements=1),
        Counts(errors=0, elements=2),
        Counts(errors=1, elements=2),
        Counts(errors=2, elements=2),
        Counts(errors=3, elements=4),
        Counts(errors=4, elements=6),
        Counts(errors=8, elements=6),
        Counts(errors=8, elements=7),
    ]


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_none_skips_last_observation_if_redundant(
    itype: IterableType,
) -> None:
    logs: List[Counts] = []
    alist_or_list(to_inverses("12---3456-", logs), itype)
    assert logs == [
        Counts(errors=0, elements=1),
        Counts(errors=0, elements=2),
        Counts(errors=1, elements=2),
        Counts(errors=2, elements=2),
        Counts(errors=3, elements=4),
        Counts(errors=4, elements=6),
    ]


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_1(itype: IterableType) -> None:
    logs: List[Counts] = []
    alist_or_list(to_inverses("12---3456-----", logs, every=1), itype)
    assert logs == [
        Counts(errors=0, elements=1),
        Counts(errors=0, elements=2),
        Counts(errors=1, elements=2),
        Counts(errors=2, elements=2),
        Counts(errors=3, elements=2),
        Counts(errors=3, elements=3),
        Counts(errors=3, elements=4),
        Counts(errors=3, elements=5),
        Counts(errors=3, elements=6),
        Counts(errors=4, elements=6),
        Counts(errors=5, elements=6),
        Counts(errors=6, elements=6),
        Counts(errors=7, elements=6),
        Counts(errors=8, elements=6),
    ]


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_2(itype: IterableType) -> None:
    logs: List[Counts] = []
    alist_or_list(to_inverses("12---3456-----", logs, every=2), itype)
    assert logs == [
        Counts(errors=0, elements=1),
        Counts(errors=0, elements=2),
        Counts(errors=1, elements=2),
        Counts(errors=2, elements=2),
        Counts(errors=3, elements=4),
        Counts(errors=3, elements=6),
        Counts(errors=4, elements=6),
        Counts(errors=6, elements=6),
        Counts(errors=8, elements=6),
    ]


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_2_skips_last_observation_if_redundant(
    itype: IterableType,
) -> None:
    logs: List[Counts] = []
    alist_or_list(to_inverses("12---3456-", logs, every=2), itype)
    assert logs == [
        Counts(errors=0, elements=1),
        Counts(errors=0, elements=2),
        Counts(errors=1, elements=2),
        Counts(errors=2, elements=2),
        Counts(errors=3, elements=4),
        Counts(errors=3, elements=6),
        Counts(errors=4, elements=6),
    ]


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_timedelta_adds_last_observation(itype: IterableType) -> None:
    logs: List[Counts] = []
    s = to_inverses("12---3456-----7", logs, every=datetime.timedelta(days=1))
    alist_or_list(s, itype)
    # the observer thread's initial observation may happen after the first element
    assert logs[0] in (Counts(errors=0, elements=0), Counts(errors=0, elements=1))
    assert logs[1:] == [Counts(errors=8, elements=7)]


@mark_timing_sensitive
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_timedelta_frequent(itype: IterableType) -> None:
    logs: List[Counts] = []
    # slightly under slow_identity_duration
    frequent_every = datetime.timedelta(seconds=0.95 * THROTTLE_PER.total_seconds())
    s = to_inverses("12---3456-----", logs, every=frequent_every)
    alist_or_list(s, itype)
    assert logs[0] in (Counts(errors=0, elements=0), Counts(errors=0, elements=1))
    assert logs[1:] == [
        Counts(errors=0, elements=1),
        Counts(errors=0, elements=2),
        Counts(errors=1, elements=2),
        Counts(errors=2, elements=2),
        Counts(errors=3, elements=2),
        Counts(errors=3, elements=3),
        Counts(errors=3, elements=4),
        Counts(errors=3, elements=5),
        Counts(errors=3, elements=6),
        Counts(errors=4, elements=6),
        Counts(errors=5, elements=6),
        Counts(errors=6, elements=6),
        Counts(errors=7, elements=6),
        Counts(errors=8, elements=6),
    ]


@pytest.mark.parametrize("adapt", [identity, asyncify])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_do(itype: IterableType, adapt: Callable[[Any], Any]) -> None:
    observations: List[Observation] = []
    s = stream(range(8)).observe("ints", every=2, do=adapt(observations.append))
    alist_or_list(s, itype)
    assert [observation.elements for observation in observations] == [1, 2, 4, 6, 8]


@pytest.mark.parametrize("adapt", [identity, asyncify])
@pytest.mark.parametrize("every", [None, 2, datetime.timedelta(days=1)])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_do_raise(
    itype: IterableType,
    adapt: Callable[[Any], Any],
    every: Union[None, int, datetime.timedelta],
) -> None:
    """`do` errors should be ignored"""
    elements = [1, 2, 3, 4, 5, 6, 7]
    s = stream(elements).observe("ints", every=every, do=adapt(throw_func(TestError)))
    assert alist_or_list(s, itype) == elements


@mark_timing_sensitive
@mark_refcounting_dependent
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
@pytest.mark.asyncio
async def test_observe_every_timedelta_observation_stops_on_gc(
    itype: IterableType,
) -> None:
    observations: List[Observation] = []
    sleep_time = 1
    every_seconds = 0.1
    s = ints.observe(
        "ints", every=datetime.timedelta(seconds=every_seconds), do=observations.append
    )
    it = aiter_or_iter(s, itype)
    if isinstance(it, Iterator):
        assert it.__next__() == 0
        time.sleep(sleep_time)
    else:
        assert await it.__anext__() == 0
        await asyncio.sleep(sleep_time)
    del it
    n_observations = len(observations)
    assert n_observations >= sleep_time / every_seconds
    if itype == "sync":
        time.sleep(sleep_time)
    else:
        await asyncio.sleep(sleep_time)
    # no more observations after `del`
    assert n_observations == len(observations)


@pytest.mark.parametrize(
    "every", (1, datetime.timedelta(seconds=SLOW_IDENTITY_DURATION / 10))
)
@pytest.mark.parametrize("slow_identity", (slow_identity, async_slow_identity))
@pytest.mark.parametrize("inverse", (inverse, async_inverse))
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_iterate_after_stop_does_not_retrigger_an_observation(
    itype: IterableType,
    slow_identity: Callable[..., Any],
    inverse: Callable[..., Any],
    every: Union[int, datetime.timedelta],
):
    observations: List[Observation] = []

    def observe(observation: Observation):
        observations.append(observation)

    s = (
        stream([1, 1, 0, 1, 1])
        .map(slow_identity)
        .map(inverse)
        .observe(every=every, do=observe)
    )
    it = aiter_or_iter(s, itype)

    assert anext_or_next(it, itype) == 1
    assert anext_or_next(it, itype) == 1
    with pytest.raises(ZeroDivisionError):
        anext_or_next(it, itype)
    assert anext_or_next(it, itype) == 1
    assert anext_or_next(it, itype) == 1
    with pytest.raises(stopiteration_type(itype)):
        anext_or_next(it, itype)
    assert observations
    post_stop_observations = list(observations)
    with pytest.raises(stopiteration_type(itype)):
        anext_or_next(it, itype)
    assert post_stop_observations == observations


@mark_refcounting_dependent
@pytest.mark.asyncio
async def test_observe_task_cancelled_on_del() -> None:
    s = stream([1, 2, 3]).observe("ints", every=datetime.timedelta(hours=1))

    async def anext_then_del(it: AsyncIterator) -> None:
        await it.__anext__()
        del it
        # let a few event loop iterations for the cancellation to propagate
        for _ in range(4):
            await asyncio.sleep(0)

    audit = await audit_awaitable(anext_then_del(s.__aiter__()))
    assert audit.leftover_tasks == 0


@mark_refcounting_dependent
@pytest.mark.asyncio
async def test_observe_task_ends_on_its_own_if_not_cancelled_on_del(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # make __del__ unable to cancel the task
    monkeypatch.setattr(EveryIntervalObserveAsyncIterator, "__del__", nothing)
    every = datetime.timedelta(milliseconds=10)
    s = stream([1, 2, 3]).observe("ints", every=every, do=nothing)

    async def anext_then_del_then_sleep(it: AsyncIterator) -> None:
        await it.__anext__()
        del it
        await asyncio.sleep(2 * every.total_seconds())

    audit = await audit_awaitable(anext_then_del_then_sleep(s.__aiter__()))
    assert audit.leftover_tasks == 0


@pytest.mark.parametrize("every", [None, 1, datetime.timedelta(seconds=1)])
@pytest.mark.asyncio
async def test_observe_cancellation_landing_during_do(
    every: Union[None, int, datetime.timedelta],
) -> None:
    async def just_sleep(err) -> None:
        await asyncio.sleep(0.1)

    s = stream(range(8)).observe(every=every, do=just_sleep)
    it = s.__aiter__()
    pull = asyncio.ensure_future(it.__anext__())
    await asyncio.sleep(0.01)
    pull.cancel()
    if isinstance(every, datetime.timedelta):
        # observation is done in the background, pull is not interrupted
        await pull
    else:
        # observation is done inline, cancellation is surfaced
        with pytest.raises(asyncio.CancelledError):
            await pull
    await it.aclose()


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_closed_before_activation(itype: IterableType) -> None:
    observations: List[Observation] = []
    src = MonitoredIntIterable()
    every = datetime.timedelta(milliseconds=10)
    s = stream(src).observe("ints", every=every, do=observations.append)
    it = aiter_or_iter(s, itype)
    aclose_or_close(it, itype)
    asleep_or_sleep(10 * every.total_seconds(), itype)
    assert len(observations) == 0
    assert anext_or_next(it, itype) == 0
    asleep_or_sleep(10 * every.total_seconds(), itype)
    assert len(observations) == 0
    assert src.iterators[0].close_attempted


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_every_timedelta_long_do(itype: IterableType) -> None:
    observations: List[Counts] = []
    every = datetime.timedelta(milliseconds=10)

    async def asleep_and_save(obs: Observation) -> None:
        await asyncio.sleep(0.5)
        observations.append(Counts.from_observation(obs))

    def sleep_and_save(obs: Observation) -> None:
        time.sleep(0.5)
        observations.append(Counts.from_observation(obs))

    src = range(10)
    s = stream(src).observe(
        "ints", every=every, do=(sleep_and_save if itype == "sync" else asleep_and_save)
    )
    it = aiter_or_iter(s, itype)
    assert anext_or_next(it, itype) == 0
    asleep_or_sleep(0.1, itype)
    # first observation is running
    for i in range(1, len(src)):
        assert anext_or_next(it, itype) == i
    # first observation still running
    assert len(observations) == 0
    with pytest.raises(stopiteration_type(itype)):
        anext_or_next(it, itype)
    # first observation was waited for, and a second/final one done.
    assert len(observations) == 2
    assert observations[0].elements <= 1
    assert observations[-1] == Counts(errors=0, elements=len(src))


@pytest.mark.parametrize("every", [None, 1, datetime.timedelta(seconds=10)])
@pytest.mark.parametrize("n_src_elems", [1, 0])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_repeated_next_post_stop(
    itype: IterableType, n_src_elems: int, every: Union[None, int, datetime.timedelta]
) -> None:
    observations: List[Counts] = []
    s = stream(range(n_src_elems)).observe(
        every=every, do=lambda obs: observations.append(Counts.from_observation(obs))
    )
    it = aiter_or_iter(s, itype)
    for _ in range(n_src_elems):
        anext_or_next(it, itype)
    for _ in range(8):
        with pytest.raises(stopiteration_type(itype)):
            anext_or_next(it, itype)
    assert len(observations) <= 2
    assert observations[-1] == Counts(errors=0, elements=n_src_elems)


@pytest.mark.parametrize("itype", ITERABLE_TYPES)
@pytest.mark.parametrize("every", [None, 2, datetime.timedelta(seconds=10)])
@pytest.mark.parametrize("fn", [identity, inverse])
def test_observe_do_interruption(
    itype: IterableType,
    every: Union[None, int, datetime.timedelta],
    fn: Callable[[int], int],
) -> None:
    def src() -> Iterator[int]:
        time.sleep(0.1)
        yield from range(2)

    raised = False

    def do_raise_once(obs: Observation) -> None:
        nonlocal raised
        if not raised:
            raised = True
            raise TestBaseError()

    async def ado_raise_once(obs: Observation) -> None:
        do_raise_once(obs)

    s = (
        stream(src())
        .map(fn)
        .observe(
            "ints",
            every=every,
            do=(ado_raise_once if itype == "async" else do_raise_once),
        )
    )
    it = aiter_or_iter(s, itype)
    with pytest.raises(TestBaseError):
        anext_or_next(it, itype)
    if fn is inverse:
        with pytest.raises(ZeroDivisionError):
            anext_or_next(it, itype)
    else:
        assert anext_or_next(it, itype) == 0
    assert anext_or_next(it, itype) == 1
    with pytest.raises(stopiteration_type(itype)):
        anext_or_next(it, itype)


@pytest.mark.parametrize("every", [None, 2, datetime.timedelta(seconds=10)])
@pytest.mark.parametrize("itype", ITERABLE_TYPES)
def test_observe_final_observation_on_close(
    itype: IterableType, every: Union[None, int, datetime.timedelta]
) -> None:
    observations: List[Counts] = []
    s = stream(range(4)).observe(
        "ints",
        every=every,
        do=lambda obs: observations.append(Counts.from_observation(obs)),
    )
    it = aiter_or_iter(s, itype)
    assert anext_or_next(it, itype) == 0
    assert anext_or_next(it, itype) == 1
    assert anext_or_next(it, itype) == 2
    aclose_or_close(it, itype)
    post_close_n_observations = len(observations)
    aclose_or_close(it, itype)
    aclose_or_close(it, itype)
    assert len(observations) == post_close_n_observations
    assert observations[-1] == Counts(errors=0, elements=3)
