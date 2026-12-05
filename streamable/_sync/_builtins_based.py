"""
Subclasses of the builtins `map` and `filter`, iterating at their C speed: not compiled by mypyc, which can't extend them.
"""

from typing import Callable, Generic, Iterator

from streamable._sync._base import T, U
from streamable._tools._iter import ClosableIterator, GuardedIterator, safe_close_fn


class MapIterator(map, ClosableIterator[U], Generic[T, U]):
    __slots__ = ("upstream", "_safe_close_upstream", "_closed", "into")
    upstream: Iterator[T]
    _closed: bool
    _safe_close_upstream: Callable[[], None]
    into: Callable[[T], U]

    def __new__(cls, into: Callable[[T], U], upstream: Iterator[T]) -> "MapIterator":
        if isinstance(upstream, GuardedIterator):
            safe_close_upstream = upstream.safe_close_iterator
            upstream = upstream.iterator
        else:
            safe_close_upstream = safe_close_fn(upstream)
        self = super().__new__(cls, into, upstream)
        self.upstream = upstream
        self._safe_close_upstream = safe_close_upstream
        self._closed = False
        self.into = into
        return self

    def close(self) -> None:
        if not self._closed:
            self._safe_close_upstream()
            self._closed = True


class FilterIterator(filter, ClosableIterator[T]):
    __slots__ = ("upstream", "_safe_close_upstream", "_closed", "where")
    upstream: Iterator[T]
    _closed: bool
    _safe_close_upstream: Callable[[], None]
    where: Callable[[T], object]

    def __new__(
        cls, where: Callable[[T], object], upstream: Iterator[T]
    ) -> "FilterIterator":
        if isinstance(upstream, GuardedIterator):
            safe_close_upstream = upstream.safe_close_iterator
            upstream = upstream.iterator
        else:
            safe_close_upstream = safe_close_fn(upstream)
        self = super().__new__(cls, where, upstream)
        self.upstream = upstream
        self._safe_close_upstream = safe_close_upstream
        self._closed = False
        self.where = where
        return self

    def close(self) -> None:
        if not self._closed:
            self._safe_close_upstream()
            self._closed = True
