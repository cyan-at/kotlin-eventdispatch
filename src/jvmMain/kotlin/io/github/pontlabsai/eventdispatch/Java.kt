@file:JvmName("EventDispatches")

package io.github.pontlabsai.eventdispatch

import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withTimeoutOrNull

// Java support. Java cannot override suspend functions, so these base
// classes give events plain, blocking methods that run on
// Dispatchers.IO; everything else (the dispatch classes, enqueue,
// start, stop) is already plain.

/**
 * A [CommonEvent] for Java: override [dispatchBlocking] and
 * [finishBlocking]. Each runs on `Dispatchers.IO`, so it may block.
 *
 * ```java
 * public final class Greet extends BlockingEvent {
 *     public static final EventType<Greet> TYPE = new EventType<>(Greet::new);
 *     public Greet(int id, Blackboard bb) { super(id, bb); }
 *     @Override public Object dispatchBlocking(EventDispatch ed, List<?> args) { ...; return null; }
 *     @Override public void finishBlocking(EventDispatch ed, List<?> args) { ... }
 * }
 * blackboard.set("Greet", Greet.TYPE);
 * ```
 */
abstract class BlockingEvent(eventId: Int, blackboard: Blackboard?) : CommonEvent(eventId, blackboard) {
    abstract fun dispatchBlocking(ed: EventDispatch, args: List<Any?>): Any?

    abstract fun finishBlocking(ed: EventDispatch, args: List<Any?>)

    final override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? =
        runInterruptible(Dispatchers.IO) { dispatchBlocking(ed, args) }

    final override suspend fun finish(ed: EventDispatch, args: List<Any?>) =
        runInterruptible(Dispatchers.IO) { finishBlocking(ed, args) }
}

/** A [SimEvent] for Java: [dispatchBlocking] returns the duration. */
abstract class BlockingSimEvent(eventId: Int, blackboard: Blackboard?) : SimEvent(eventId, blackboard) {
    abstract fun dispatchBlocking(ed: EventDispatch, args: List<Any?>): Double

    abstract fun finishBlocking(ed: EventDispatch, args: List<Any?>)

    final override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? =
        runInterruptible(Dispatchers.IO) { dispatchBlocking(ed, args) }

    final override suspend fun finish(ed: EventDispatch, args: List<Any?>) =
        runInterruptible(Dispatchers.IO) { finishBlocking(ed, args) }
}

/**
 * A [RecordingEvent] for Java: [runOutcomeBlocking] does the work;
 * override [dispatchBlocking] to quote a duration on the sim clock.
 * A long outcome should poll [preemptRequested] or call
 * [waitPreemptBlocking].
 */
abstract class BlockingRecordingEvent(eventId: Int, blackboard: Blackboard?) : RecordingEvent(eventId, blackboard) {
    open fun dispatchBlocking(ed: EventDispatch, args: List<Any?>): Any? = null

    abstract fun runOutcomeBlocking(ed: EventDispatch, args: List<Any?>): Any?

    final override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? =
        runInterruptible(Dispatchers.IO) { dispatchBlocking(ed, args) }

    final override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? =
        runInterruptible(Dispatchers.IO) { runOutcomeBlocking(ed, args) }

    /** Blocks until a preempt is requested (true) or [timeoutMs] passes (false); no timeout if negative. */
    fun waitPreemptBlocking(timeoutMs: Long): Boolean = runBlocking { waitPreempt(timeoutMs.takeIf { it >= 0 }) }
}

/** Blocks until [d]'s drain loop has returned (after [BlackboardQueueCVED.stop]); false on timeout. */
fun join(d: BlackboardQueueCVED, timeout: Long, unit: TimeUnit): Boolean = runBlocking {
    withTimeoutOrNull(unit.toMillis(timeout)) { d.join() } != null
}

/** Blocks until a record is buffered (or the timeout passes), then takes everything buffered. */
fun take(log: RecordingLog, timeout: Long, unit: TimeUnit): List<Record> = runBlocking { log.take(unit.toMillis(timeout)) }
