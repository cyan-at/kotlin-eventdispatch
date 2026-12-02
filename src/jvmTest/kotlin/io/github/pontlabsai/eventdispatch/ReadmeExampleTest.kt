package io.github.pontlabsai.eventdispatch

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Test

// The README example, verbatim but for collecting output.
private val out = java.util.Collections.synchronizedList(ArrayList<String>())
private val done = CompletableDeferred<Unit>()

// Greet prints, then hands off to the next event.
class Greet(id: Int, bb: Blackboard?) : CommonEvent(id, bb) {
    companion object : EventType<Greet>(::Greet)

    override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
        out.add("hello, ${args[0]}")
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
        out.add("bye, ${args[0]}")
        done.complete(Unit)
    }
}

class ReadmeExampleTest {
    @Test
    fun example() = runBlocking {
        val blackboard = Blackboard() // the blackboard is the registry
        blackboard["Greet"] = Greet
        blackboard["Bye"] = Bye

        val d = CSBQCVED(blackboard, "main")
        d.start()
        // waits for a round of "a" and "b", then runs Greet
        d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"))
        d.enqueue(item("CSRelease", "a,b", 0, 0))
        withTimeout(5000) { done.await() }
        d.stop()
        d.join()
        assertEquals(listOf("hello, world", "bye, world"), out.toList())
    }
}
