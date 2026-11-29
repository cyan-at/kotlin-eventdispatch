# Changelog

## 0.3.0

First release. Implements eventdispatch spec 0.3, base profile (core, queue, cs),
on the JVM target.

- Events are `suspend` functions; each runs in its own coroutine.
- `enqueue`, `start` and `stop` are plain functions, callable from any thread.
- Passes all 36 base conformance scenarios of spec v0.3.1, including under stress.
