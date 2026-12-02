package io.github.pontlabsai.eventdispatch

import kotlin.concurrent.Volatile
import kotlin.coroutines.CoroutineContext
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/** The blackboard key of the recordings field (spec recording.md#blackboard-keys). */
const val RECORDINGS_KEY: String = "recordings"

/** The outcome of a preempted event's record. */
const val PREEMPTED: String = "PREEMPTED"

/** A record (spec schemas/record.schema.json): field name to value, as the reference's dict. */
typealias Record = Map<String, Any?>

/** The recordings field: a buffer with exactly one consumer. Safe for concurrent use. */
class RecordingLog {
    private val lock = SyncLock()
    private var records = ArrayList<Record>()
    private val arrived = Condition()

    fun append(r: Record) {
        lock.locked { records.add(r) }
        arrived.notifyAll()
    }

    /** Suspends until a record is buffered (or [timeoutMs] passes), then takes everything buffered. */
    suspend fun take(timeoutMs: Long? = null): List<Record> {
        val seen = arrived.generation
        if (pending == 0) {
            if (timeoutMs == null) arrived.await(seen) else arrived.awaitFor(timeoutMs, seen)
        }
        return lock.locked { records.also { records = ArrayList() } }
    }

    /** Records buffered now (not yet taken). */
    val pending: Int get() = lock.locked { records.size }

    /** A copy of everything buffered; does not consume. */
    fun snapshot(): List<Record> = lock.locked { ArrayList(records) }
}

/**
 * An event that opts in to recording (spec recording.md): the
 * reference's `RecordingEvent`. Subclasses override [dispatch] (the
 * quote, on the sim clock) and [runOutcome], and optionally
 * [onPreempt]; never [finish]. Its type is a [RecordingEventType],
 * which accepts an item with no tokens.
 */
abstract class RecordingEvent(eventId: Int, blackboard: Blackboard?) : ClockedEvent(eventId, blackboard) {
    /** Whether this record requests the consumer's attention. */
    @Volatile
    var wake: Boolean = true

    /** Set when the outcome consumed less than quoted (sim clock settling). */
    @Volatile
    var actualDuration: Double? = null

    /** @suppress The outcome a wall-clock run produced. */
    @Volatile
    var outcome: Any? = null

    private val preempt = CompletableDeferred<Unit>()

    /** Keeps the arguments and returns a duration quote; the default quotes nothing (wall clock only). */
    override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = null

    /** The work: produces and applies the outcome, and returns it. */
    abstract suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any?

    /** Called when preempted; may set [wake]; may return notes. Must not change world state. */
    open fun onPreempt(ed: EventDispatch): Map<String, Any?>? = null

    /** Only reached on a dispatch that does not record: runs the outcome. */
    override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
        runOutcome(ed, args)
    }

    /** True once the dispatch has asked this event to stop. */
    fun preemptRequested(): Boolean = preempt.isCompleted

    /** Suspends until a preempt is requested (true), or [timeoutMs] passes (false). */
    suspend fun waitPreempt(timeoutMs: Long? = null): Boolean {
        if (timeoutMs == null) {
            preempt.await()
            return true
        }
        return withTimeoutOrNull(timeoutMs) { preempt.await() } != null
    }

    /** @suppress */
    fun requestPreempt() {
        preempt.complete(Unit)
    }
}

/** A [RecordingEvent]'s type: the recording deserialize, which allows zero tokens. */
open class RecordingEventType<out E : RecordingEvent>(constructor: EventConstructor<E>) : EventType<E>(constructor) {
    override fun deserialize(ed: EventDispatch, blackboard: Blackboard, tokens: List<Any?>): Deserialized =
        Deserialized(ed.reserveEventId(), blackboard, tokens)
}

/**
 * The reference's `RecordingMixin`: writes a record when a recording
 * event completes, on any clock. Kotlin has no mixins, so this is an
 * interface with the shared behavior as default methods; each clock's
 * dispatch implements [clockNow], [outcomeOf], and optionally
 * [clockFields], [wasPreempted] and [settle], and calls
 * [recordingDispatchFinish] from its `dispatchFinish`.
 */
interface RecordingMixin {
    val blackboard: Blackboard?

    /** `blackboard["recordings"]`. */
    val recordings: RecordingLog get() = blackboard!![RECORDINGS_KEY] as RecordingLog

    fun clockNow(): Double

    suspend fun outcomeOf(event: RecordingEvent, args: List<Any?>): Any?

    fun clockFields(event: RecordingEvent): Map<String, Any?> = emptyMap()

    fun wasPreempted(event: RecordingEvent): Boolean = false

    fun settle(event: RecordingEvent) {}

    fun record(event: RecordingEvent, args: List<Any?>, outcome: Any?, fields: Map<String, Any?> = emptyMap()): Record {
        val r = LinkedHashMap<String, Any?>()
        r["event_id"] = event.getId()
        r["event"] = eventNameOf(event)
        r["args"] = args.toList()
        r["started_at"] = event.startedAt
        r["t"] = clockNow()
        r.putAll(clockFields(event))
        r["wake"] = event.wake
        r["outcome"] = outcome
        event.actualDuration?.let { r["actual_duration"] = it }
        r.putAll(fields)
        recordings.append(r)
        return r
    }

    fun recordPreempted(event: RecordingEvent, args: List<Any?>, fields: Map<String, Any?> = emptyMap()): Record {
        val ed = this as EventDispatch
        val f = LinkedHashMap<String, Any?>()
        val notes = event.onPreempt(ed)
        if (!notes.isNullOrEmpty()) f["notes"] = notes
        val elapsed = event.startedAt?.let { clockNow() - it }
        f["elapsed"] = elapsed
        val q = event.quotedDuration
        if (q != null && q != 0.0 && elapsed != null) f["progress"] = elapsed / q
        f.putAll(fields)
        return record(event, args, PREEMPTED, f)
    }

    /**
     * The reference's `RecordingMixin.dispatch_finish` for a recording
     * event: record its outcome (or PREEMPTED), settle the clock. The
     * caller unregisters the event and releases its id afterwards.
     */
    suspend fun recordingDispatchFinish(event: RecordingEvent, args: List<Any?>) {
        val ed = this as EventDispatch
        if (event.dispatchFailed) {
            wasPreempted(event) // forget it as live
            return
        }
        val outcome = try {
            outcomeOf(event, args)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            ed.logException("run_outcome", event, e)
            wasPreempted(event)
            return
        }
        if (wasPreempted(event)) {
            recordPreempted(event, args, mapOf("partial_outcome" to outcome))
        } else {
            record(event, args, outcome)
            settle(event)
        }
    }
}

/**
 * Recording on the sim clock: the reference's
 * `SimClockRecordingDispatch(blackboard, name)`. A recording event's
 * `runOutcome` runs at completion time; its record carries the quote.
 */
open class SimClockRecordingDispatch @kotlin.jvm.JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : SimClockCSBQCVED(blackboard, name, context), RecordingMixin {
    override fun registerBlackboardAssets(blackboard: Blackboard, name: String) {
        super.registerBlackboardAssets(blackboard, name)
        blackboard.getOrPut(RECORDINGS_KEY) { RecordingLog() }
    }

    override fun clockNow(): Double = now

    override suspend fun outcomeOf(event: RecordingEvent, args: List<Any?>): Any? = event.runOutcome(this, args)

    override fun clockFields(event: RecordingEvent): Map<String, Any?> = mapOf("duration" to (event.quotedDuration ?: 0.0))

    override suspend fun dispatchFinish(event: Event, args: List<Any?>) {
        if (event !is RecordingEvent) return super.dispatchFinish(event, args)
        try {
            recordingDispatchFinish(event, args)
        } finally {
            unregisterLive(event.getId())
            releaseEventId(event.getId())
        }
    }

    /** Settles the clock back to started_at + actual_duration (spec recording.md#settling). */
    override fun settle(event: RecordingEvent) {
        val actual = event.actualDuration ?: return
        val started = event.startedAt ?: return
        val settled = started + actual
        if (settled >= now) return // at or beyond the quote: recorded, never settled
        if (engineAttached) {
            logger.log(
                Level.ERROR,
                "$edId: cannot settle the clock for ${eventNameOf(event)}@${event.getId()} back from $now to $settled: " +
                    "stepWorld() steps an engine, which has already stepped to the quote",
                null,
            )
            return
        }
        val next = timeToNext()
        if (next != null && now + next < settled) return
        now = settled
    }

    /** A cancelled recording event's PREEMPTED record is written now. */
    override fun cancel(eventId: Int): Boolean {
        val (event, args) = takePending(eventId) ?: return false
        if (event is RecordingEvent) recordPreempted(event, args)
        return true
    }
}

/**
 * Recording on the wall clock: the reference's
 * `WallClockRecordingDispatch(blackboard, name)`. A recording event's
 * `dispatch` runs first (its quote is ignored), then `runOutcome`; the
 * record is written when it returns. [now] is monotonic seconds.
 */
open class WallClockRecordingDispatch @kotlin.jvm.JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : CSBQCVED(blackboard, name, context), Clocked, RecordingMixin {
    private val origin = TimeSource.Monotonic.markNow()
    private val wallLock = SyncLock()
    private val live = HashMap<Int, RecordingEvent>()
    private val cancelled = HashSet<Int>()

    override val now: Double get() = origin.elapsedNow().inWholeNanoseconds / 1e9

    override fun registerBlackboardAssets(blackboard: Blackboard, name: String) {
        super.registerBlackboardAssets(blackboard, name)
        blackboard.getOrPut(RECORDINGS_KEY) { RecordingLog() }
    }

    override fun clockNow(): Double = now

    override fun dispatch(event: Event, args: List<Any?>) {
        if (event !is RecordingEvent) return super.dispatch(event, args)
        check(dispatchSwitch) { "dispatch switch is off" }
        event.eventDispatch = this
        event.startedAt = now
        val id = event.getId()
        wallLock.locked { live[id] = event }
        val job = scope.launch(start = CoroutineStart.LAZY) {
            Handoff.at("dispatch")
            event.dispatchFailed = false
            try {
                event.dispatch(this@WallClockRecordingDispatch, args) // keeps the arguments; the quote is ignored
                event.outcome = event.runOutcome(this@WallClockRecordingDispatch, args)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                event.dispatchFailed = true
                logException("run_outcome", event, e)
            }
            Handoff.at("finish")
            dispatchFinish(event, args)
        }
        registerLive(id, job)
        job.start()
    }

    override suspend fun dispatchFinish(event: Event, args: List<Any?>) {
        if (event !is RecordingEvent) return super.dispatchFinish(event, args)
        try {
            recordingDispatchFinish(event, args)
        } finally {
            unregisterLive(event.getId())
            releaseEventId(event.getId())
        }
    }

    override suspend fun outcomeOf(event: RecordingEvent, args: List<Any?>): Any? = event.outcome

    override fun wasPreempted(event: RecordingEvent): Boolean = wallLock.locked {
        live.remove(event.getId())
        cancelled.remove(event.getId())
    }

    /** Asks a running recording event to stop; its PREEMPTED record is written when it returns. */
    open fun cancel(eventId: Int): Boolean {
        val event = wallLock.locked {
            live[eventId]?.also { cancelled.add(eventId) }
        } ?: return false
        event.requestPreempt()
        return true
    }

    /** Recording events running now. */
    val runningRecordings: List<Int> get() = wallLock.locked { live.keys.toList() }
}
