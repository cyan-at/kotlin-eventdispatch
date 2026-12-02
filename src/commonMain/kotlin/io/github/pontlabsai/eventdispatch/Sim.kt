package io.github.pontlabsai.eventdispatch

import kotlin.concurrent.Volatile
import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.yield

/** A dispatch with a clock: the sim and wall-clock levels. */
interface Clocked {
    val now: Double
}

/**
 * An event that reads its dispatch's clock (the reference's
 * `ClockedEvent`): the dispatch stamps [startedAt] and [quotedDuration].
 */
abstract class ClockedEvent(eventId: Int, blackboard: Blackboard?) : Event(eventId, blackboard) {
    @Volatile
    var startedAt: Double? = null

    @Volatile
    var quotedDuration: Double? = null

    /** The dispatch's clock. */
    fun now(): Double? = (eventDispatch as? Clocked)?.now

    /** Clock time since the event started. */
    fun elapsed(): Double? {
        val n = now() ?: return null
        return startedAt?.let { n - it }
    }

    /** Elapsed over quoted duration, when there is a positive quote. */
    fun progress(): Double? {
        val e = elapsed() ?: return null
        val q = quotedDuration ?: return null
        return if (q > 0) e / q else null
    }
}

/**
 * An event on the sim clock (the reference's `SimEvent`): [dispatch]
 * returns the duration (a number >= 0) and keeps the arguments; [finish]
 * is the completion step.
 */
abstract class SimEvent(eventId: Int, blackboard: Blackboard?) : ClockedEvent(eventId, blackboard)

private class Scheduled(val at: Double, val seq: Long, val event: Event, val args: List<Any?>)

/** Completions fired between yields, so a long run never starves other coroutines. */
private const val YIELD_EVERY = 256

/**
 * The sim level (spec trunk.md#simclockcsbqcved): the reference's
 * `SimClockCSBQCVED(blackboard, name)`. Its clock, [now], starts at 0
 * and moves only when an event completes; [run] fires one completion per
 * cycle, soonest first, ties in quote order. A subclass that steps an
 * engine overrides [stepWorld] and [engineAttached].
 */
open class SimClockCSBQCVED @kotlin.jvm.JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : CSBQCVED(blackboard, name, context), Clocked {
    @Volatile
    override var now: Double = 0.0

    private val simLock = SyncLock()
    private val pending = HashMap<Int, Scheduled>()
    private var seq = 0L
    private val csOutstanding = HashSet<String>()
    private var fired = 0

    /** Quotes the event inline and schedules its completion; the CS pair dispatches threaded. */
    override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean {
        if (item.isNotEmpty() && (item[0] == "CSWait" || item[0] == "CSRelease")) return queueDoDispatch(blackboard, item)
        try {
            require(item.isNotEmpty()) { "empty item" }
            val type = blackboard[item[0] as? String ?: throw IllegalArgumentException("item name ${item[0]} is not a string")]
                as? EventType<*> ?: throw IllegalArgumentException("no event type registered as ${item[0]}")
            val d = type.deserialize(this, blackboard, item.drop(1))
            val event = type.new(d.eventId, d.blackboard)
            check(dispatchSwitch) { "dispatch switch is off" }
            event.eventDispatch = this
            // dispatch's return is the duration: it quotes and keeps the arguments
            val quote = event.dispatch(this, d.args)
            val duration = (quote as? Number)?.toDouble()
            require(duration != null && duration.isFinite() && duration >= 0) {
                "sim-time protocol: dispatch() must return a duration >= 0, got $quote"
            }
            if (event is ClockedEvent) {
                event.startedAt = now
                event.quotedDuration = duration
            }
            simLock.locked { pending[event.getId()] = Scheduled(now + duration, seq++, event, d.args) }
            return true
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            logger.log(Level.WARN, "$edId: failed dispatch $item", e)
            return false
        }
    }

    /** Steps the world from [fromT] to [toT]. Base: no world. Engine adapters override it, and [engineAttached]. */
    open suspend fun stepWorld(fromT: Double, toT: Double) {}

    /** Whether [stepWorld] steps an engine: then a settled clock cannot move back. Override with [stepWorld]. */
    open val engineAttached: Boolean get() = false

    /** Fires the soonest scheduled completion; its event id, or null. */
    open suspend fun advanceOne(): Int? {
        // taking it is one step: a cancel from now on is a no-op
        val next = simLock.locked {
            pending.values.minWithOrNull(compareBy<Scheduled>({ it.at }, { it.seq }))
                ?.also { pending.remove(it.event.getId()) }
        } ?: return null
        stepWorld(now, next.at)
        now = next.at
        registerLive(next.event.getId(), Job())
        Handoff.at("finish")
        dispatchFinish(next.event, next.args)
        if (++fired % YIELD_EVERY == 0) yield()
        return next.event.getId()
    }

    /** Removes a scheduled completion; its event and arguments, or null. */
    fun takePending(eventId: Int): Pair<Event, List<Any?>>? =
        simLock.locked { pending.remove(eventId) }?.let { it.event to it.args }

    /** Removes a scheduled completion: the event never finishes. An unknown id does nothing. */
    open fun cancel(eventId: Int): Boolean = takePending(eventId) != null

    fun hasPending(): Boolean = simLock.locked { pending.isNotEmpty() }

    /** Completions scheduled and not yet fired or cancelled. */
    val scheduledEvents: Int get() = simLock.locked { pending.size }

    /** Clock time until the next scheduled completion, or null. */
    fun timeToNext(): Double? = simLock.locked { pending.values.minOfOrNull { it.at } }?.let { it - now }

    /**
     * The CS gate as a verdict: false while an accepted CSWait is not yet
     * waiting; never blocks. Once open, CSReleases dispatch threaded.
     */
    override suspend fun priorCb(blackboard: Blackboard): Boolean {
        Handoff.at("gate")
        val ids = dispatchCsWaits(blackboard)
        val s = volatileOf(blackboard)
        simLock.locked { csOutstanding.addAll(ids) }
        val still = simLock.locked { csOutstanding.toList() }.filter { s.outstanding(listOf(it)) }
        simLock.locked {
            csOutstanding.clear()
            csOutstanding.addAll(still)
        }
        if (still.isNotEmpty()) return false
        val releases = (blackboard[queueName] as BlackboardQueue).takeIf { it.isNotEmpty() && it[0] == "CSRelease" }
        for (r in releases) queueDoDispatch(blackboard, r)
        return true
    }

    /** Idle only when nothing is queued and nothing is scheduled. */
    override suspend fun idle(blackboard: Blackboard): Boolean =
        (blackboard[queueName] as BlackboardQueue).isEmpty() && !hasPending()

    /** Fires one completion per cycle; gated with nothing scheduled, waits for a registration. */
    override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) {
        if (hasPending()) advanceOne()
        else if (!gateOpen) volatileOf(blackboard).csCv.awaitFor(100)
    }
}
