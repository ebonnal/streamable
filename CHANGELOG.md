# Changelog

`streamable` follows *MAJOR.MINOR.PATCH* semantic versioning, expect breaking changes only in *MAJOR* version bumps (though typing-only changes can occur in *MINOR* bumps).

## [Unreleased]

- sync iterations: the sequential `.catch`, `.flatten`, `.group` (without `within`), `.observe`, `.skip`, `.take` and `.throttle` are compiled with mypyc on CPython >= 3.10 (GIL builds): up to 10 times faster per element. Binary wheels are published for Linux, macOS and Windows; elsewhere, and with the `STREAMABLE_NO_SPEEDUPS` environment variable set (at build or at run time), the pure-Python implementation is used, with the same behavior.

## [2.1.0]

- `.__iter__` now returns a `streamable.stream_iterator` exposing a `.close()` method.

- `.__aiter__` now returns a `streamable.stream_aiterator` exposing an `.aclose()` method.

- all operations can resume after an upstream `BaseException` (generator-based operations used to only survive `Exception`s).

- `.take`: the predicate form of `until` must now be passed as a keyword arg to pass type checks (aligning with `.skip`).

- `.flatten`: handle inner `AsyncIterable`s during sync iterations too.

- `.flatten`: accepts client-provided executor as `concurrency: int | ThreadPoolExecutor`.

- `.flatten`: new `as_completed: bool` param, similar to `.map`/`.do`.

- a sync iteration over a `stream` involving async functions or an `AsyncIterable` source no longer sets the current event loop.

- concurrent `.map`/`.do`: now leverage a `.buffer` directly before them to yield already available results instead of blocking on upstream if the buffer is empty.

## [2.0.0]

`stream` lowercase is now preferred over `Stream`.

All `a*` methods have been merged into their sync counterparts. All operations now accept both sync and async functions.

Operations changes:

- **[methods merged]** `.map`/`.amap` → `.map`
  - **[kwarg renamed]** `ordered` → `as_completed` (inverted semantics)
  - **[kwarg removed]**: `via`
  - *[kwarg extended]* `concurrency` can now be an `Executor`
  - *[pos arg renamed]* `transformation` → `into`
- **[methods merged + renamed]** `.foreach`/`.aforeach` → `.do`
  - same changes as `.map`
- **[methods merged]** `.filter`/`.afilter` → `.filter`
  - *[pos arg renamed]* `predicate` → `where`
- **[methods merged]** `.flatten`/`.aflatten` → `.flatten`
- **[methods merged]** `.group`/`.agroup`/`.groupby`/`.agroupby` → `.group`
  - **[output change]** now `.group(by=...)` yields `(key, elements)` tuples.
  - **[kwarg renamed]** `interval` → `within`
  - **[kwarg renamed]** `size` → `up_to`
- **[methods merged]** `.skip`/`.askip` → `.skip`
  - **[kwargs merged]** `count` and `until` params merged into one `until: int | Callable`
- **[methods merged + renamed]** `.truncate`/`.atruncate` → `.take`
  - **[kwargs merged]** `count` and `when` params merged into one `until: int | Callable`
- **[methods merged]** `.catch`/`.acatch` → `.catch`
  - **[kwarg removed]** `finally_raise`
  - **[kwarg renamed + re-typed]** `replacement: T` → `replace: Callable[[Exception], U]`
  - **[kwarg renamed]** `when` → `where`
  - *[new kwarg]* add `do` for side effect on catch
- **[methods merged]** `.throttle`/`.athrottle` → `.throttle`
  - **[pos arg renamed + required]** `count` → `up_to`, now required
  - **[kwarg required]** `per`, now required
- `.observe`
  - **[pos arg renamed]** `what` → `subject`
  - *[new kwarg]* add optional `every: int | timedelta` param for periodic observation
  - *[new kwarg]* add `do` for custom observation

- **[methods removed]** `.distinct`/`.adistinct`
- **[methods removed]** `.count` / `.acount`
- **[methods removed]** `.display`
