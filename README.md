# kotlin-eventdispatch

Kotlin Multiplatform implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched in its own coroutine, and finished — and only an event's
`finish` decides what is dispatched next.

**eventdispatch spec v0.3.3: base, sim, recording, on the trunk.**
Library versions 0.3.x implement spec 0.3. The classes, their names and
their inheritance match the reference,
[python-eventdispatch](https://github.com/pontlabsai/python-eventdispatch),
with camelCase methods. Targets: JVM (including Android); iOS is planned.
Usable from Java (see [Java](#java)).

## Install

1. **Package:** [`io.github.pontlabsai:eventdispatch` on Maven Central](https://central.sonatype.com/artifact/io.github.pontlabsai/eventdispatch) (JVM 17+ and Android).
2. **Install (Gradle):** `implementation("io.github.pontlabsai:eventdispatch:0.3.3")`. Maven: `io.github.pontlabsai:eventdispatch-jvm:0.3.3`. [JitPack](https://jitpack.io/#pontlabsai/kotlin-eventdispatch): add `maven("https://jitpack.io")`, then `com.github.pontlabsai.kotlin-eventdispatch:eventdispatch-jvm:v0.3.3`.
3. **Use:** `import io.github.pontlabsai.eventdispatch.*`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Go](https://github.com/pontlabsai/go-eventdispatch) · [TypeScript](https://github.com/pontlabsai/typescript-eventdispatch) · [Rust](https://github.com/pontlabsai/rust-eventdispatch) · [C++](https://github.com/pontlabsai/cpp-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## Example

```kotlin
import io.github.pontlabsai.eventdispatch.*
import kotlinx.coroutines.*

// Greet prints, then hands off to the next event.
class Greet(id: Int, bb: Blackboard?) : CommonEvent(id, bb) {
    companion object : EventType<Greet>(::Greet)

    override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
        println("hello, ${args[0]}")
        return null
    }

    override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
        (ed as BlackboardQueueCVED).enqueue(item("Bye", args[0]))
    }
}

class Bye(id: Int, bb: Blackboard?) : CommonEvent(id, bb) {
    companion object : EventType<Bye>(::Bye)

    override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = null

    override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
        println("bye, ${args[0]}")
        (ed as BlackboardQueueCVED).stop()
    }
}

fun main() = runBlocking {
    val blackboard = Blackboard() // the blackboard is the registry
    blackboard["Greet"] = Greet
    blackboard["Bye"] = Bye

    val d = CSBQCVED(blackboard, "main")
    d.start()
    // waits for a round of "a" and "b", then runs Greet
    d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"))
    d.enqueue(item("CSRelease", "a,b", 0, 0))
    d.join()
}
```

## The trunk

Each class extends the one above it, and every level is usable on its
own and as a base to branch from (spec `trunk.md`); every class is `open`:

| Class | Extends | Adds |
|---|---|---|
| `EventDispatch` | | `dispatch(event, args)` in its own coroutine, then `dispatchFinish`; the switch; pooled ids |
| `BlackboardQueueCVED` | `EventDispatch` | `<name>_queue`, `<name>_cv`, `<name>_hb` on the blackboard; `run(blackboard)` drains the queue |
| `CSBQCVED` | `BlackboardQueueCVED` | `CSWait` / `CSRelease`: the composite-semaphore gate |
| `SimClockCSBQCVED` | `CSBQCVED` | a sim clock; `stepWorld`, `cancel`, `now` |
| `SimClockRecordingDispatch` | `SimClockCSBQCVED` + `RecordingMixin` | a record per completion, on the sim clock |
| `WallClockRecordingDispatch` | `CSBQCVED` + `RecordingMixin` | a record per completion, on the wall clock |

1. **Blackboard**: shared by every dispatch on it. It holds the event
   types by name (`blackboard["Greet"] = Greet`), each dispatch
   (`<name>_dispatch`), its queue keys, the CS state (`volatile`) and
   `recordings`.
2. **Item**: `List<Any?>` of `[name, arg1, ...]`, as decoded from JSON;
   `item(name, args...)` builds one. An event's `EventType` (usually its
   companion object) holds the constructor and
   `deserialize(ed, blackboard, tokens)`.
3. **Event**: constructed as `(eventId, blackboard)`. `suspend fun dispatch(ed, args)`
   does the work in its own coroutine (its result is the duration quote
   on a sim clock); `suspend fun finish(ed, args)` runs when it returns
   and enqueues what is next. An exception in `dispatch` releases the
   event without `finish`; one in `finish` is logged and the dispatch
   carries on.
4. **Run**: `run(blackboard)` waits while `idle`, then runs one cycle:
   `priorCb` (false closes the gate), `drain` → `doDispatch(item)` per
   item, `postCb`, then `afterDrain(gateOpen)`. `start`, `stop`, `join`
   and `close` run it as a coroutine (on `Dispatchers.Default` unless you
   pass another `context`).
5. **Switch**: `dispatchSwitch = false` refuses dispatches (items are
   dropped) until it is turned back on.
6. **CS**: `CSWait` holds a pending item until every one of its lefts has
   been released by `CSRelease`; `clearCsWaits(blackboard)` releases
   waits without their pending items.

### Branching

Subclass any level and override only the hooks you need:

```kotlin
class Routed(bb: Blackboard) : BlackboardQueueCVED(bb, "main") {
    override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
        super.doDispatch(blackboard, if (item[0] == "Alias") listOf("Greet") + item.drop(1) else item)
}
```

### Sim clock and recording

`SimClockCSBQCVED` runs events on a simulated clock that moves only when
an event completes: a `SimEvent`'s `dispatch` returns its duration, and
its `finish` runs at completion time, in completion-time order, ties in
quote order. Override `stepWorld` (and `engineAttached`) to step an
engine's world before each completion.

A `RecordingEvent` (override `runOutcome`; its type is a
`RecordingEventType`) gets a record per completion from
`SimClockRecordingDispatch` or `WallClockRecordingDispatch`, in
`blackboard["recordings"]`; `take(timeoutMs)` returns everything
buffered. On the wall clock, `cancel(id)` asks the event to stop
(`waitPreempt`), and its PREEMPTED record is written when it returns.

## Java

Every dispatch class has plain constructors, and `enqueue`, `start` and
`stop` are plain methods, callable from any thread. Events written in
Java extend `BlockingEvent`, `BlockingSimEvent` or
`BlockingRecordingEvent`, whose methods block (they run on
`Dispatchers.IO`):

```java
public final class Greet extends BlockingEvent {
    public static final EventType<Greet> TYPE = new EventType<>(Greet::new);

    public Greet(int id, Blackboard bb) { super(id, bb); }

    @Override public Object dispatchBlocking(EventDispatch ed, List<?> args) {
        System.out.println("hello, " + args.get(0));
        return null;
    }

    @Override public void finishBlocking(EventDispatch ed, List<?> args) {
        ((BlackboardQueueCVED) ed).enqueue(CoreKt.item("Bye", args.get(0)));
    }
}

Blackboard blackboard = new Blackboard();
blackboard.set("Greet", Greet.TYPE);
CSBQCVED d = new CSBQCVED(blackboard, "main");
d.start();
// ...
d.stop();
EventDispatches.join(d, 5, TimeUnit.SECONDS);
```

`EventDispatches.join` and `EventDispatches.take` (for recordings) are
the blocking forms of `join` and `take`. Two JVM names differ from the
Kotlin ones, because `java.lang.Object` has final methods of the same
names: `Condition.notifyAll()` is `signalAll()` and
`BlackboardQueueCVED.notify()` is `wake()`.

### Branching from Java

The hooks are Kotlin `suspend` functions, so each level has a Java
twin whose hooks are plain methods: `BlockingBlackboardQueueCVED`,
`BlockingCSBQCVED`, `BlockingSimClockCSBQCVED`,
`BlockingSimClockRecordingDispatch` and `BlockingWallClockRecordingDispatch`.
Override `idleBlocking`, `priorCbBlocking`, `drainBlocking`,
`doDispatchBlocking`, `postCbBlocking`, `afterDrainBlocking` (and
`stepWorldBlocking` on the sim levels); `super.xBlocking(...)` runs the
level's own hook. They run on `Dispatchers.IO`, so they may block.

```java
class Gated extends BlockingCSBQCVED {
    Gated(Blackboard bb) { super(bb, "main"); }

    @Override public boolean priorCbBlocking(Blackboard bb) {
        return ready() && super.priorCbBlocking(bb); // then the CS gate
    }

    @Override public boolean doDispatchBlocking(Blackboard bb, List<?> item) {
        return super.doDispatchBlocking(bb, route(item));
    }
}
```

The conformance suite runs every branch scenario twice: once with a
Kotlin branch and once with the same branch written in Java
(`src/jvmTest/java/.../JavaBranches.java`).

## Build and test

The spec is a git submodule at `spec/`:

```bash
git submodule update --init
./gradlew jvmTest                                                     # unit, Java, conformance
./gradlew jvmTest --tests '*ConformanceTest*' -Dstress=10 -Dseed=1    # random delays at every hand-off
```

`Handoff.hook` is the seam the stress mode uses: it is called wherever
work moves between coroutines, and random delays there must never change
an outcome.

## License

Apache-2.0
