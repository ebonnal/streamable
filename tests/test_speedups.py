import _thread
import os
import threading
from itertools import islice, repeat
from typing import Any, Callable

import pytest

from streamable import stream
from streamable._sync import _base, _sequential
from tests.tools.skip import mark_timing_sensitive


@pytest.mark.skipif(
    "STREAMABLE_EXPECT_SPEEDUPS" not in os.environ,
    reason="STREAMABLE_EXPECT_SPEEDUPS not set",
)
def test_compiled_as_expected() -> None:
    expected = os.environ["STREAMABLE_EXPECT_SPEEDUPS"] == "1"
    for module in (_base, _sequential):
        compiled = not (module.__file__ or "").endswith(".py")
        assert compiled == expected, module


@mark_timing_sensitive
@pytest.mark.parametrize(
    "operation, size",
    [
        (lambda s: s.skip(10**10), 10**9),
        (lambda s: s.skip(until=bool), 10**9),
        (lambda s: s.group(), 2 * 10**7),
        (lambda s: s.group(by=bool), 2 * 10**7),
    ],
)
def test_long_loops_are_interruptible(
    operation: Callable[["stream[int]"], "stream[Any]"], size: int
) -> None:
    # the compiled loops pulling many elements without yielding must let the other threads run (here the timer) and the signal handlers too (here the resulting Ctrl+C)
    iterator = iter(operation(stream(islice(repeat(0), size))))
    threading.Timer(0.01, _thread.interrupt_main).start()
    # if the loop is not interruptible, the interruption lands after this `try` and errors the test
    try:
        next(iterator)
    except KeyboardInterrupt:
        pass
    else:
        pytest.fail("not interrupted")  # pragma: no cover
