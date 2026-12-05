import os

from streamable._tools._mypyc import import_uncompiled

# before any import of the modules compiled by mypyc (see `setup.py`)
if os.environ.get("STREAMABLE_NO_SPEEDUPS"):  # pragma: no branch
    import_uncompiled("streamable._sync._base")
    import_uncompiled("streamable._sync._sequential")
