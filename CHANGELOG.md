# Changelog

## 0.3.2

- Repository and JitPack group now point at `pontlabsai`
  (`com.github.pontlabsai`, `pontlabsai/kotlin-eventdispatch`). Maven
  Central coordinates stay `io.github.cyan-at:eventdispatch`. No code
  changes.

## 0.3.1

- Published to Maven Central as `io.github.cyan-at:eventdispatch`, and buildable
  on JitPack. No changes to the library code.
- kotlinx-coroutines-core is now an `api` dependency: `Job` and
  `CoroutineContext` appear in the public API, so users need it on their
  compile classpath.

## 0.3.0

First release. Implements eventdispatch spec 0.3, base profile (core, queue, cs),
on the JVM target.

- Events are `suspend` functions; each runs in its own coroutine.
- `enqueue`, `start` and `stop` are plain functions, callable from any thread.
- Passes all 36 base conformance scenarios of spec v0.3.1, including under stress.
