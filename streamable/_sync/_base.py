"""
The bases of the sync operators, compiled by mypyc along with `streamable._sync._sequential` where possible (see `setup.py`).
"""

import datetime
import time
from abc import abstractmethod
from collections import deque
from threading import Event
from typing import (
    Callable,
    Deque,
    Generic,
    Optional,
    TypeVar,
)

from streamable._tools._iter import (
    ClosableIterator,
    GuardedIterator,
    safe_close_fn,
)
from streamable._tools._mypyc import mypyc_attr
from streamable._tools._observation import Observation

T = TypeVar("T")
U = TypeVar("U")
Exc = TypeVar("Exc", bound=Exception)


@mypyc_attr(allow_interpreted_subclasses=True)
class _BaseOperationIterator(ClosableIterator[U], Generic[T, U]):
    """
    Provides `.close` of owned upstream, and unwraps upstream if it's a `GuardedIterator`.
    """

    __slots__ = (
        "upstream",
        "_upstream_next",
        "_closed",
        "_safe_close_upstream",
        "_closure_attempted",
    )

    def __init__(self, upstream: ClosableIterator[T]) -> None:
        if isinstance(upstream, GuardedIterator):
            self.upstream = upstream.iterator
            self._safe_close_upstream = upstream.safe_close_iterator
        else:
            self.upstream = upstream
            self._safe_close_upstream = safe_close_fn(upstream)
        self._upstream_next: Callable[[], T] = self.upstream.__next__
        self._closed = False
        self._closure_attempted = False

    def close(self) -> None:
        if not self._closed:
            self._safe_close_upstream()
            self._closed = True

    def _attempt_close_and_stop(self) -> None:
        try:
            raise StopIteration
        finally:
            if not self._closure_attempted:
                self._closure_attempted = True
                self.close()


@mypyc_attr(allow_interpreted_subclasses=True)
class _BaseObserveIterator(_BaseOperationIterator[T, T]):
    __slots__ = (
        "subject",
        "do",
        "_elements",
        "_errors",
        "_emissions_observed",
        "_elements_observed",
        "_errors_observed",
        "_activated",
        "_start_point",
        "_do_base_exception",
        "_stopped",
        "_in_flight_elem",
        "_in_flight_error",
        "_elements_threshold",
        "_maybe_in_flight",
    )

    def __init__(
        self,
        upstream: ClosableIterator[T],
        subject: str,
        do: Callable[[Observation], object],
    ) -> None:
        super().__init__(upstream)
        self.subject = subject
        self.do = do
        self._elements = 0
        self._errors = 0
        self._emissions_observed: Optional[int] = None
        self._elements_observed = 0
        self._errors_observed = 0
        self._activated = False
        self._start_point: float = 0.0
        self._do_base_exception: Optional[BaseException] = None
        self._stopped = Event()
        self._in_flight_elem: Deque[T] = deque(maxlen=1)
        self._in_flight_error: Deque[Exception] = deque(maxlen=1)
        # the elements count of the next observation
        self._elements_threshold = 0
        # set before anything is put in flight
        self._maybe_in_flight = False

    @property
    def _emissions(self) -> int:
        return self._elements + self._errors

    def _observation(self) -> Observation:
        self._start_point = self._start_point or time.perf_counter()
        return Observation(
            subject=self.subject,
            elapsed=datetime.timedelta(seconds=time.perf_counter() - self._start_point),
            errors=self._errors,
            elements=self._elements,
        )

    def _activate(self) -> None:
        self._start_point = time.perf_counter()
        self._activated = True

    def _observe(self) -> None:
        self._emissions_observed = self._emissions
        try:
            self.do(self._observation())
        except Exception:
            pass
        except BaseException as e:
            self._do_base_exception = e

    def _reraise_do_base_exception(self) -> None:
        if self._do_base_exception is not None:
            try:
                raise self._do_base_exception
            finally:
                self._do_base_exception = None

    @abstractmethod
    def _threshold(self, observed: int) -> int: ...

    def __next__(self) -> T:
        if not self._activated:
            self._activate()
            self._elements_threshold = self._threshold(self._elements_observed)
        if self._maybe_in_flight:
            if self._in_flight_error or self._in_flight_elem:
                return self._next_in_flight()
            self._maybe_in_flight = False
        try:
            elem = self._upstream_next()
        except StopIteration:
            self._terminate()
            raise
        except Exception as e:
            self._maybe_in_flight = True
            self._in_flight_error.append(e)
            self._errors += 1
            if self._errors >= self._threshold(self._errors_observed):
                self._errors_observed = self._errors
                self._observe()
            self._reraise_do_base_exception()
            raise self._in_flight_error.pop()
        self._elements += 1
        if self._elements >= self._elements_threshold:
            self._maybe_in_flight = True
            self._in_flight_elem.append(elem)
            self._elements_observed = self._elements
            self._elements_threshold = self._threshold(self._elements_observed)
            self._observe()
            self._reraise_do_base_exception()
            return self._in_flight_elem.pop()
        if self._do_base_exception is not None:
            self._maybe_in_flight = True
            self._in_flight_elem.append(elem)
            self._reraise_do_base_exception()
        return elem

    def _next_in_flight(self) -> T:
        """
        An element or an error was left in flight by an interrupted `__next__`.
        """
        self._reraise_do_base_exception()
        if self._in_flight_error:
            raise self._in_flight_error.pop()
        return self._in_flight_elem.pop()

    def _terminate(self) -> None:
        self._stopped.set()
        if (
            self._emissions_observed is None
            or self._emissions > self._emissions_observed
        ):
            self._observe()
        self._reraise_do_base_exception()

    def close(self) -> None:
        if not self._closed:
            if self._activated:
                self._terminate()
            self._safe_close_upstream()
            self._closed = True
