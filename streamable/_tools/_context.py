from concurrent.futures import Executor, Future, ThreadPoolExecutor
from contextvars import copy_context
from threading import Thread
from typing import TYPE_CHECKING, Callable, TypeVar

if TYPE_CHECKING:
    from typing import ParamSpec

    P = ParamSpec("P")

T = TypeVar("T")


def submit_with_context(
    executor: Executor, func: "Callable[P, T]", *args: "P.args", **kwargs: "P.kwargs"
) -> "Future[T]":
    if type(executor) is not ThreadPoolExecutor:
        return executor.submit(func, *args, **kwargs)
    context = copy_context()
    return executor.submit(lambda: context.run(func, *args, **kwargs))


def daemon_thread_with_context(
    target: "Callable[P, object]", *args: "P.args", **kwargs: "P.kwargs"
) -> Thread:
    return Thread(
        target=copy_context().run,
        args=(target, *args),
        kwargs=kwargs,
        daemon=True,
    )
