import os
import platform
import sys
import sysconfig

from setuptools import setup


def _ext_modules() -> list:
    if (
        platform.python_implementation() != "CPython"
        or sys.version_info < (3, 10)
        or sysconfig.get_config_var("Py_GIL_DISABLED")
        or os.environ.get("STREAMABLE_NO_SPEEDUPS")
    ):
        return []
    from mypyc.build import mypycify

    extensions = mypycify(
        ["streamable/_sync/_base.py", "streamable/_sync/_sequential.py"],
        opt_level="3",
        # the runtime they share, as `streamable/_sync__mypyc` (and not top-level)
        group_name="streamable._sync",
    )
    for extension in extensions:
        # without a C compiler, the pure-Python source is used
        extension.optional = True
    return extensions


setup(ext_modules=_ext_modules())
