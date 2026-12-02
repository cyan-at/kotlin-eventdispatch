# Changelog

## 0.3.3

Restructured into the trunk of spec 0.3.3, with the reference's class
names and inheritance, and adds the sim and recording profiles and Java
support. **Breaking:** the 0.3.2 API (`Dispatcher`, `Registry`, `Env`,
`register`, `withCS`) is gone.

- Levels (all `open`): `EventDispatch` → `BlackboardQueueCVED` →
  `CSBQCVED` → `SimClockCSBQCVED` → `SimClockRecordingDispatch`, and
  `WallClockRecordingDispatch` (extends `CSBQCVED`); `RecordingMixin` is
  an interface both recording dispatches implement.
- Events extend `CommonEvent`, `SimEvent` or `RecordingEvent` and are
  constructed as `(eventId, blackboard)`; an `EventType` (usually the
  companion object) is kept on the blackboard under the event's name.
- The blackboard is the registry and holds `<name>_queue`, `<name>_cv`,
  `<name>_hb`, `<name>_dispatch`, `volatile` and `recordings`.
- Overridable hooks: `dispatch`, `dispatchFinish`, `reserveEventId` /
  `releaseEventId`, `idle`, `priorCb`, `drain`, `doDispatch`, `postCb`,
  `afterDrain`, `stepWorld`, `engineAttached`, `cancel`.
- Java: `BlockingEvent`, `BlockingSimEvent`, `BlockingRecordingEvent`;
  a `Blocking*` twin of every level whose hooks (`priorCbBlocking`,
  `doDispatchBlocking`, ...) Java can override and call `super` on;
  `EventDispatches.join` / `take`; plain constructors (`@JvmOverloads`).
  The branch scenarios also run against branches written in Java.
- Passes all 58 conformance scenarios of the claimed profiles (spec
  v0.3.3), including the trunk branches, under stress too.

## 0.3.2

- **Breaking:** package renamed `io.github.cyanat.eventdispatch` →
  `io.github.pontlabsai.eventdispatch`, and Maven Central coordinates
  renamed `io.github.cyan-at:eventdispatch` →
  `io.github.pontlabsai:eventdispatch`. Update imports and the dependency
  coordinate.
- Repository and JitPack group now point at `pontlabsai`
  (`com.github.pontlabsai`, `pontlabsai/kotlin-eventdispatch`). No changes
  to the library code beyond the package rename.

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
