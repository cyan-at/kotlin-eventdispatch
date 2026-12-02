package io.github.pontlabsai.eventdispatch

import java.util.Collections
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class TrunkTest {
    private val log: MutableList<String> = Collections.synchronizedList(ArrayList())

    private suspend fun until(cond: () -> Boolean) = withTimeout(5000) { while (!cond()) delay(2) }

    private fun has(s: String) = synchronized(log) { s in log }

    private open inner class Rec(id: Int, bb: Blackboard?) : CommonEvent(id, bb) {
        override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
            log.add("d:${args[0]}"); return null
        }
        override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
            log.add("f:${args[0]}")
        }
    }

    private fun rec(onFinish: (suspend (EventDispatch) -> Unit)? = null, fail: Boolean = false) = EventType { id, bb ->
        object : Rec(id, bb) {
            override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
                super.dispatch(ed, args)
                if (fail) throw RuntimeException("boom")
                return null
            }
            override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
                super.finish(ed, args)
                onFinish?.invoke(ed)
            }
        }
    }

    private suspend fun BlackboardQueueCVED.shutdown() {
        stop()
        join()
        close()
    }

    @Test
    fun core() = runBlocking {
        val bb = Blackboard()
        val d = EventDispatch(bb, "core")
        assertTrue(bb["core"] === d)
        val t = rec()
        val a = d.reserveEventId()
        val b = d.reserveEventId()
        d.dispatch(t.new(a, bb), listOf(1))
        d.dispatch(t.new(b, bb), listOf(2))
        until { has("f:1") && has("f:2") && d.liveEvents == 0 }
        assertEquals(listOf(0, 1), listOf(a, b))
        assertTrue(d.reserveEventId() <= 1) // recycled
        d.dispatchSwitch = false
        assertTrue(runCatching { d.dispatch(t.new(9, bb), listOf(9)) }.isFailure)
        d.close()
    }

    @Test
    fun queue() = runBlocking {
        val bb = Blackboard()
        bb["B"] = rec()
        bb["A"] = rec({ ed -> (ed as BlackboardQueueCVED).enqueue(item("B", 2)) })
        bb["Bad"] = rec(fail = true)
        val q = BlackboardQueueCVED(bb, "t").also { it.logger = Logger.Discard }
        q.start()
        q.enqueue(item("A", 1))
        until { has("f:2") }
        assertEquals(listOf("d:1", "f:1", "d:2", "f:2"), synchronized(log) { log.toList() })
        // a producer may use the blackboard keys directly
        (bb["t_queue"] as BlackboardQueue).add(item("B", 3))
        (bb["t_cv"] as Condition).notifyAll()
        until { has("f:3") }
        q.enqueue(item("Bad", 4), emptyList(), item("Nope", 5), listOf("B"), item("B", 6))
        until { has("f:6") && q.liveEvents == 0 }
        assertFalse(has("f:4"))
        val first = q.reserveEventId()
        var n = 1
        while (q.reserveEventId() != first) n++
        assertEquals(MAX_EVENT_ID, n) // ids cycle
        q.shutdown()
    }

    private class Gated(bb: Blackboard) : BlackboardQueueCVED(bb, "t") {
        val seen: MutableList<Boolean> = Collections.synchronizedList(ArrayList())
        @Volatile var n = 0
        override suspend fun priorCb(blackboard: Blackboard): Boolean = if (++n == 1) false else super.priorCb(blackboard)
        override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) { seen.add(gateOpen) }
        override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
            super.doDispatch(blackboard, if (item[0] == "Alias") listOf("A") + item.drop(1) else item)
    }

    @Test
    fun branch() = runBlocking {
        val bb = Blackboard()
        bb["A"] = rec()
        val g = Gated(bb)
        g.start()
        g.enqueue(item("Alias", 1))
        until { has("f:1") }
        assertEquals(listOf(false, true), g.seen.take(2))
        g.shutdown()
    }

    @Test
    fun cs() = runBlocking {
        val bb = Blackboard()
        bb["A"] = rec()
        val d = CSBQCVED(bb, "t")
        d.start()
        Handoff.hook = { site -> if (site == "semaphore.acquire") delay(50) }
        try {
            d.enqueue(item("CSWait", "a", "w1", "A", 1), item("CSRelease", "a", 0, 0))
            until { has("f:1") }
        } finally {
            Handoff.hook = null
        }
        assertTrue(bb["volatile"] is CsState)
        d.enqueue(item("CSWait", "b", "w2", "A", 2))
        until { d.semaphore("b")?.waiting("w2") == true }
        d.clearCsWaits(bb)
        until { d.liveEvents == 0 && d.semaphore("b") == null }
        delay(20)
        assertFalse(has("f:2"))
        d.shutdown()
    }

    private inner class Step(id: Int, bb: Blackboard?) : SimEvent(id, bb) {
        override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = args[1]
        override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
            log.add("${args[0]}@${(ed as Clocked).now}")
            (ed as BlackboardQueueCVED).enqueue(*args.drop(2).map { @Suppress("UNCHECKED_CAST") (it as List<Any?>) }.toTypedArray())
        }
    }

    /**
     * Quiet means nothing queued, scheduled or live, held for 20 polls in a
     * row: between taking an item off the queue and scheduling it, all
     * three read zero for a moment, so one reading is not enough.
     */
    private suspend fun quiet(d: SimClockCSBQCVED) = withTimeout(5000) {
        var stable = 0
        while (stable < 20) {
            stable = if (d.queueLength == 0 && d.scheduledEvents == 0 && d.liveEvents == 0) stable + 1 else 0
            delay(2)
        }
    }

    private class Engine(bb: Blackboard) : SimClockCSBQCVED(bb, "s") {
        val steps: MutableList<Pair<Double, Double>> = Collections.synchronizedList(ArrayList())
        override suspend fun stepWorld(fromT: Double, toT: Double) { steps.add(fromT to toT) }
        override val engineAttached: Boolean get() = true
    }

    @Test
    fun sim() = runBlocking {
        val bb = Blackboard()
        bb["S"] = EventType { id, b -> Step(id, b) }
        val d = SimClockCSBQCVED(bb, "s")
        d.start()
        d.enqueue(item("S", "a", 3, listOf("S", "c", 1)), item("S", "b", 2, listOf("S", "d", 2)), item("S", "e", 4))
        quiet(d)
        assertEquals(listOf("b@2.0", "a@3.0", "e@4.0", "d@4.0", "c@4.0"), synchronized(log) { log.toList() }) // ties in quote order
        assertFalse(d.cancel(0) || d.cancel(12345))
        d.shutdown()

        val bb2 = Blackboard()
        bb2["S"] = EventType { id, b -> Step(id, b) }
        val e = Engine(bb2)
        e.start()
        e.enqueue(item("S", "x", 2, listOf("S", "y", 3)))
        quiet(e)
        assertEquals(listOf(0.0 to 2.0, 2.0 to 5.0), e.steps.toList())
        e.shutdown()
    }

    class Quick(id: Int, bb: Blackboard?) : RecordingEvent(id, bb) {
        override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = args[0]
        override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? {
            (args.getOrNull(1) as? Number)?.let { actualDuration = it.toDouble() }
            return "DONE"
        }
    }

    class Slow(id: Int, bb: Blackboard?) : RecordingEvent(id, bb) {
        override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? {
            waitPreempt()
            return "STOPPED"
        }
    }

    private class RecEngine(bb: Blackboard) : SimClockRecordingDispatch(bb, "s") {
        override suspend fun stepWorld(fromT: Double, toT: Double) {}
        override val engineAttached: Boolean get() = true
    }

    @Test
    fun recording() = runBlocking {
        val bb = Blackboard()
        bb["Q"] = RecordingEventType(::Quick)
        bb["S"] = EventType { id, b -> Step(id, b) }
        val d = SimClockRecordingDispatch(bb, "s")
        d.start()
        d.enqueue(item("Q", 4, 1))
        quiet(d)
        val r = d.recordings.snapshot()
        assertEquals(1, r.size)
        assertEquals("Quick", r[0]["event"])
        assertEquals(4.0, r[0]["t"])
        assertEquals(1.0, d.now, 0.0) // settled
        d.enqueue(item("S", "next", 1))
        quiet(d)
        assertTrue(has("next@2.0"))
        d.shutdown()

        val bb2 = Blackboard()
        bb2["Q"] = RecordingEventType(::Quick)
        val e = RecEngine(bb2).also { it.logger = Logger.Discard }
        e.start()
        e.enqueue(item("Q", 4, 1))
        quiet(e)
        assertEquals(4.0, e.now, 0.0) // settling refused with an engine attached
        e.shutdown()

        val bb3 = Blackboard()
        bb3["S"] = RecordingEventType(::Slow)
        val w = WallClockRecordingDispatch(bb3, "w")
        w.start()
        w.enqueue(listOf("S"))
        until { w.runningRecordings.size == 1 }
        assertTrue(w.cancel(0))
        val recs = w.recordings.take(2000)
        assertEquals(1, recs.size)
        assertEquals(PREEMPTED, recs[0]["outcome"])
        assertEquals("STOPPED", recs[0]["partial_outcome"])
        w.shutdown()
    }
}
