Changelog
=========

All notable changes to this project will be documented in this file.

The format is loosely based on [Keep a Changelog](https://keepachangelog.com).

[0.3.1] - 2026-12-04
-------------------

### Fixed

- Built-in selectable registrations use positional-only guards,
  allowing type checkers such as ty to resolve their parameter types.
- Type checkers can bind routine and selectable methods with named receivers
  and infer selection results from methods that return a noio context manager.

[0.3] - 2026-11-03
-----------------

### Changed

- Accessing routine, selectable, and context manager methods is much cheaper,
  roughly halving the cost of queue operations and selection.

### Fixed

- Queue, Event, and selection operations no longer stall every thread
  for milliseconds at a time on free-threaded CPython 3.15.
  Each operation used to create decorated functions,
  and renaming a function there pauses all threads in the process.

[0.2] - 2026-11-02
-----------------

### Added

- `noio.Queue` for buffered FIFO queues with selectable puts and gets,
  bounded or unbounded capacity, and draining or immediate shutdown.
  Operations that cannot continue after shutdown raise `noio.ShutDown`.

- `noio.Event` for persistent completion.

- `noio.cancel` for cancellation scopes with explicit cancellation, a shared timeout, and shielding,
  and `noio.CancelledError` for cancellation delivered at IO.

- `@noio.selectable.selectable` to make a function or method usable directly or as a selectable,
  with context-manager registrations and custom direct-call implementations.

- `noio.select.select` to wait for one of several selectable operations,
  with correlated index and value types in its results.

- `noio.cleared_mode` to adapt an ordinary callable
  to clear the coroutine execution mode before calling it,
  then restore the previous mode when the function completes.
  The mode is set automatically when entering a routine,
  so coroutine implementations can call the `.a()` versions
  without needing to know whether they are being driven by an ordinary call or an async runtime.
  Clearing this allows the callable to establish a new mode,
  such as when calling into another IO runtime.
  It supports both decorator and call-site forms.

- `Routine.fn` to provide an ordinary-function implementation
  while retaining the coroutine implementation for async runtimes.
  Ordinary calls use this implementation,
  as do awaited `.a()` calls within a coroutine driven by an ordinary call.
  Like `cleared_mode`, it clears the mode before calling the function,
  then restores the previous mode when the function completes.
  The override may accept broader arguments while preserving `.a()`'s signature.

- `noio.selectable.Selector`, `SelectorGuard`, and `selectors()`
  for acquiring selection guards together and completing selectable operations.
  `SelectionCollisionError` rejects guards belonging to the same selection.
- `@noio.contextmanager` to create context managers supporting both
  `with` and `async with` from an async generator.
  `.fn` supplies an ordinary generator implementation.
  Context managers can also decorate existing routines.
- `noio.ContextManager` as an abstract base class
  for context managers with routine entry and exit methods.

- `noio.sleep` to pause execution using the current IO runtime
  or provide a timeout in select operations.

[0.1] - 2026-10-17
-----------------

Initial experimental release.
Requires Python 3.15 or later.

### Added

- `@noio.routine` to support ordinary calls and awaited `.a()` calls
  from a single coroutine implementation.
- A guard against ordinary routine calls inside routine implementations.

[0.3.1]: https://github.com/ryanhiebert/noio/releases/tag/0.3.1
[0.3]: https://github.com/ryanhiebert/noio/releases/tag/0.3
[0.2]: https://github.com/ryanhiebert/noio/releases/tag/0.2
[0.1]: https://github.com/ryanhiebert/noio/releases/tag/0.1
