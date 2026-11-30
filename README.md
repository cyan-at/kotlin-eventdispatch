# kotlin-eventdispatch

Kotlin Multiplatform implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched in its own coroutine, and finished — and only an event's
`finish` decides what is dispatched next.

**eventdispatch spec v0.3: base** (core, queue, cs). Library versions
0.3.x implement spec 0.3. Targets: JVM (including Android); iOS is planned.

## Install

1. **Package:** [`io.github.pontlabsai:eventdispatch` on Maven Central](https://central.sonatype.com/artifact/io.github.pontlabsai/eventdispatch) (JVM 17+ and Android).
2. **Install (Gradle):** `implementation("io.github.pontlabsai:eventdispatch:0.3.2")`. Maven: `io.github.pontlabsai:eventdispatch-jvm:0.3.2`. [JitPack](https://jitpack.io/#pontlabsai/kotlin-eventdispatch): add `maven("https://jitpack.io")`, then `com.github.pontlabsai.kotlin-eventdispatch:eventdispatch-jvm:v0.3.2`.
3. **Use:** `import io.github.pontlabsai.eventdispatch.*`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Go](https://github.com/pontlabsai/go-eventdispatch) · [TypeScript](https://github.com/pontlabsai/typescript-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

Works from Java too: `enqueue`, `start` and `stop` are plain functions,
callable from any thread.

## Example

```kotlin
import io.github.pontlabsai.eventdispatch.*
import kotlinx.coroutines.*

// Greet prints, then hands off to the next event.
class Greet : Event {
    override suspend fun dispatch(env: Env, args: List<Any?>) = println("hello, ${args[0]}")
    override suspend fun finish(env: Env, args: List<Any?>) = env.enqueue(item("Bye", args[0]))
}

class Bye(private val done: CompletableDeferred<Unit>) : Event {
    override suspend fun dispatch(env: Env, args: List<Any?>) {}
    override suspend fun finish(env: Env, args: List<Any?>) {
        println("bye, ${args[0]}")
        done.complete(Unit)
    }
}

fun main() = runBlocking {
    val done = CompletableDeferred<Unit>()
    val d = Dispatcher("main", withCS = true)
    d.register("Greet") { Greet() }
    d.register("Bye") { Bye(done) }
    d.start()

    // waits for a round of "a" and "b", then runs Greet
    d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"))
    d.enqueue(item("CSRelease", "a,b", 0, 0))
    done.await()
    d.stop()
    d.join()
    d.close()
}
```

## Concepts

1. **Item**: `List<Any?>` of `[name, arg1, ...]`, as decoded from JSON; `item(name, args...)` builds one.
2. **Event**: `suspend fun dispatch(env, args)` does the work in its own coroutine;
   `suspend fun finish(env, args)` runs when it returns and enqueues what is next.
   An exception in `dispatch` releases the event without `finish`;
   one in `finish` is logged and the dispatcher carries on.
3. **Dispatcher**: `Dispatcher(name, ...)`, `register`, `enqueue`, `start`,
   `stop`, `join`, `close`. Events run on `Dispatchers.Default` unless you pass
   another `context`. Setting `switch = false` drops items until it is turned back on.
4. **CS** (`withCS = true`): `CSWait` holds a pending item until every one of
   its lefts has been released by `CSRelease`; `clearCSWaits()` releases
   waits without their pending items.
5. **Clockless**: nothing in this library waits on a timer.

## Build and test

The spec is a git submodule at `spec/`:

```bash
git submodule update --init
./gradlew jvmTest                                                     # unit + conformance
./gradlew jvmTest --tests '*ConformanceTest*' -Dstress=10 -Dseed=1    # random delays at every hand-off
```

`Handoff.hook` is the seam the stress mode uses: it is called wherever
work moves between coroutines, and random delays there must never change
an outcome.

## License

Apache-2.0
