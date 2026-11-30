package io.github.pontlabsai.eventdispatch

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Test

/** The README example, kept compiling and passing. */
class ReadmeExampleTest {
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

    @Test fun example(): Unit = runBlocking {
        val done = CompletableDeferred<Unit>()
        val d = Dispatcher("main", withCS = true)
        d.register("Greet") { Greet() }
        d.register("Bye") { Bye(done) }
        d.start()

        // waits for a round of "a" and "b", then runs Greet
        d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"))
        d.enqueue(item("CSRelease", "a,b", 0, 0))
        withTimeout(5000) { done.await() }
        d.stop()
        d.join()
        d.close()
    }
}
