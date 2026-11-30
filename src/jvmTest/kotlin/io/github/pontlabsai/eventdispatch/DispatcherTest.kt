package io.github.pontlabsai.eventdispatch

import java.util.Collections
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class DispatcherTest {
    private val log: MutableList<String> = Collections.synchronizedList(ArrayList())

    private inner class Rec(
        val onDispatch: suspend (Env, List<Any?>) -> Unit = { _, _ -> },
        val onFinish: suspend (Env, List<Any?>) -> Unit = { _, _ -> },
    ) : Event {
        override suspend fun dispatch(env: Env, args: List<Any?>) { log += "d:${args[0]}"; onDispatch(env, args) }
        override suspend fun finish(env: Env, args: List<Any?>) { log += "f:${args[0]}"; onFinish(env, args) }
    }

    @After fun clearHook() { Handoff.hook = null }

    private suspend fun until(timeoutMs: Long = 3000, cond: () -> Boolean) {
        withTimeout(timeoutMs) { while (!cond()) delay(5) }
    }

    private fun withDispatcher(withCS: Boolean = false, body: suspend (Dispatcher) -> Unit): Unit = runBlocking {
        val d = Dispatcher("t", withCS = withCS, logger = Logger.Discard)
        d.start()
        try { body(d) } finally {
            d.clearCSWaits(); d.stop()
            withTimeoutOrNull(2000) { d.join() }
            d.close()
        }
    }

    @Test fun finishEnqueuesNext() = withDispatcher { d ->
        d.register("A") { Rec(onFinish = { env, _ -> env.enqueue(item("B", 2)) }) }
        d.register("B") { Rec() }
        d.enqueue(item("A", 1))
        until { "f:2" in log }
        assertEquals(listOf("d:1", "f:1", "d:2", "f:2"), log.toList())
    }

    @Test fun dispatchErrorSkipsFinishAndReleases() = withDispatcher { d ->
        d.register("Bad") { Rec(onDispatch = { _, _ -> throw IllegalStateException("boom") }) }
        d.register("Ok") { Rec() }
        d.enqueue(item("Bad", 1), item("Ok", 2))
        until { "f:2" in log && d.liveEvents == 0 }
        assertFalse("f:1" in log)
    }

    @Test fun finishErrorIsLoggedAndDispatcherCarriesOn() = withDispatcher { d ->
        d.register("Bad") { Rec(onFinish = { _, _ -> throw IllegalStateException("boom") }) }
        d.register("Ok") { Rec() }
        d.enqueue(item("Bad", 1))
        until { d.liveEvents == 0 && "f:1" in log }
        d.enqueue(item("Ok", 2))
        until { "f:2" in log }
    }

    @Test fun unknownAndMalformedItemsAreDropped() = withDispatcher { d ->
        d.register("Ok") { Rec() }
        d.enqueue(item("Nope", 1), listOf(42), item("Ok"), item("Ok", 3))
        until { "f:3" in log }
        assertEquals(listOf("d:3", "f:3"), log.toList())
    }

    @Test fun switchOffDropsItems() = withDispatcher { d ->
        d.register("Ok") { Rec() }
        d.switch = false
        d.enqueue(item("Ok", 1))
        delay(100)
        assertTrue(log.isEmpty())
        d.switch = true
        d.enqueue(item("Ok", 2))
        until { "f:2" in log }
        assertFalse("d:1" in log)
    }

    @Test fun idsWrapAt30000() = withDispatcher { d ->
        val ids = Collections.synchronizedList(ArrayList<Int>())
        d.register("Id", Deserializers.AnyArguments) {
            object : Event {
                override suspend fun dispatch(env: Env, args: List<Any?>) {}
                override suspend fun finish(env: Env, args: List<Any?>) { ids += env.id }
            }
        }
        d.enqueueAll(List(MAX_EVENT_ID + 2) { item("Id") })
        until(20_000) { ids.size == MAX_EVENT_ID + 2 }
        assertEquals((0 until MAX_EVENT_ID).toSet() , ids.toSet())
        assertEquals(4, ids.count { it < 2 })
    }

    @Test fun enqueueFromManyThreads() = withDispatcher { d ->
        val n = java.util.concurrent.atomic.AtomicInteger()
        d.register("N", Deserializers.AnyArguments) {
            object : Event {
                override suspend fun dispatch(env: Env, args: List<Any?>) { n.incrementAndGet() }
                override suspend fun finish(env: Env, args: List<Any?>) {}
            }
        }
        val threads = List(8) { Thread { repeat(500) { d.enqueue(item("N")) } } }
        threads.forEach { it.start() }; threads.forEach { it.join() }
        until { n.get() == 4000 }
    }

    @Test fun stopEndsTheLoop(): Unit = runBlocking {
        val d = Dispatcher("t", logger = Logger.Discard)
        d.start()
        d.stop()
        assertTrue(withTimeoutOrNull(2000) { d.join() } != null)
        d.close()
    }

    // -- composite semaphore ----------------------------------------------

    @Test fun semaphoreReleasesAfterAllLefts(): Unit = runBlocking {
        val cs = CompositeSemaphore(listOf("a", "b"))
        val got = async(Dispatchers.Default) { cs.acquire("r") }
        until { cs.waiting("r") }
        cs.release("a", 7)
        delay(50); assertFalse(got.isCompleted)
        cs.release("b", 7)
        assertEquals(7, withTimeout(1000) { got.await() })
    }

    @Test fun semaphoreReacquireAfterRelease(): Unit = runBlocking {
        val cs = CompositeSemaphore(listOf("a"))
        repeat(250) { // crosses ROLLOVER twice
            val got = async(Dispatchers.Default) { cs.acquire("r") }
            until { cs.waiting("r") }
            cs.release("a", it)
            assertEquals(it, withTimeout(1000) { got.await() })
        }
    }

    @Test fun semaphoreSwapUnderLoad(): Unit = runBlocking {
        val cs = CompositeSemaphore(listOf("a"))
        coroutineScope {
            repeat(200) { round ->
                val ws = List(20) { i -> async(Dispatchers.Default) { cs.acquire("r$i") } }
                until { (0 until 20).all { cs.waiting("r$it") } }
                cs.release("a", round)
                assertEquals(List(20) { round }, withTimeout(2000) { ws.awaitAll() })
            }
        }
    }

    @Test fun addLeftWaitsForTheRoundToEnd(): Unit = runBlocking {
        val cs = CompositeSemaphore(listOf("a", "b"))
        val got = async(Dispatchers.Default) { cs.acquire("r") }
        until { cs.waiting("r") }
        cs.release("a")                       // round is open
        val adding = async(Dispatchers.Default) { cs.addLeft("c") }
        delay(50); assertFalse(adding.isCompleted)
        cs.release("b")                       // round ends
        withTimeout(1000) { got.await(); adding.await() }
        val next = async(Dispatchers.Default) { cs.acquire("r") }
        until { cs.waiting("r") }
        cs.release("a"); cs.release("b")
        delay(50); assertFalse("c is now a left", next.isCompleted)
        cs.release("c")
        withTimeout(1000) { next.await() }
    }

    @Test fun duplicateRightIsRejected(): Unit = runBlocking {
        val cs = CompositeSemaphore(listOf("a"))
        val first = async(Dispatchers.Default) { cs.acquire("r") }
        until { cs.waiting("r") }
        val second = runCatching { cs.acquire("r") }
        assertTrue(second.exceptionOrNull() is RightWaitingException)
        cs.release("a"); withTimeout(1000) { first.await() }
    }

    // -- CS gate under forced timing ------------------------------------

    private fun cswaitDispatcher(d: Dispatcher) {
        d.register("Ok") { Rec() }
    }

    /** A CSWait slow to reach its semaphore must still hold the gate (7b):
     *  a CSRelease in the same batch must not run before the right is waiting. */
    @Test fun gateWaitsForSlowCSWait() = withDispatcher(withCS = true) { d ->
        cswaitDispatcher(d)
        Handoff.hook = { site -> if (site == "semaphore.acquire") delay(150) }
        d.enqueue(item("CSWait", "a", "w1", "Ok", 1), item("CSRelease", "a", 0, 0))
        until { "f:1" in log }
    }

    /** A CSWait that joins a semaphore while the previous user is still
     *  cleaning up must keep the registration, so a later round reaches it (6). */
    @Test fun lateJoinerIsReleased() = withDispatcher(withCS = true) { d ->
        cswaitDispatcher(d)
        val first = java.util.concurrent.atomic.AtomicBoolean(true)
        Handoff.hook = { site -> if (site == "cswait.cleanup" && first.getAndSet(false)) delay(300) }
        d.enqueue(item("CSWait", "a", "w1", "Ok", 1))
        until { d.semaphore("a")?.waiting("w1") == true }
        d.enqueue(item("CSRelease", "a", 0, 0))       // w1 released; its cleanup is slow
        until { d.semaphore("a")?.waiting("w1") == false }
        d.enqueue(item("CSWait", "a", "w2", "Ok", 2)) // joins the same semaphore
        until { d.semaphore("a")?.waiting("w2") == true }
        until { "f:1" in log }                        // w1's cleanup has run
        d.enqueue(item("CSRelease", "a", 0, 0))
        until { "f:2" in log }
    }

    /** Gate signals that arrive while the gate is not yet waiting are not lost (7a). */
    @Test fun gateSignalNotLost() = withDispatcher(withCS = true) { d ->
        cswaitDispatcher(d)
        Handoff.hook = { site -> if (site == "gate.wait") delay(50) }
        repeat(20) { i ->
            d.enqueue(item("CSWait", "k$i", "w$i", "Ok", i))
        }
        until { d.liveEvents == 20 }
        repeat(20) { i -> d.enqueue(item("CSRelease", "k$i", 0, 0)) }
        until { (0 until 20).all { "f:$it" in log } }
    }
}
