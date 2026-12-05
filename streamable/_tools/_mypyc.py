"""
Support of `streamable._sync._base` and `streamable._sync._sequential`, compiled by mypyc where possible (see `setup.py`).

Not compiled itself: mypyc would compile the `else` branch below as unreachable.
"""

import importlib.util
import os
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from mypy_extensions import mypyc_attr as mypyc_attr
else:
    # read by mypyc at compile time: not a runtime dependency
    def mypyc_attr(*args, **kwargs):
        return lambda cls: cls


def import_uncompiled(name: str) -> None:
    """
    Imports the pure-Python source of the module `name`, which would otherwise be shadowed by its compiled version.
    """
    package, _, module = name.rpartition(".")
    path = os.path.join(
        os.path.dirname(sys.modules[package].__file__ or ""), f"{module}.py"
    )
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    sys.modules[name] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sys.modules[name])
