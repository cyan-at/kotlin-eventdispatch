package io.github.pontlabsai.eventdispatch

import kotlin.concurrent.Volatile
import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/** The eventdispatch specification version implemented: v0.3.x implement spec 0.3. */
const val SPEC_VERSION: String = "0.3"

/** A queue item: `[name, arg1, arg2, ...]`, as decoded from JSON. */
typealias Item = List<Any?>

/** Builds an [Item]: `item("Greet", "world")`. */
fun item(name: String, vararg args: Any?): Item = listOf(name, *args)

// -- blackboard -------------------------------------------------------------

/**
 * The key/value store every dispatch and event on it shares (the
 * reference's blackboard dict). It is also the registry: event types
 * are kept under their names (`blackboard["Greet"] = Greet`), each
 * dispatch under `<name>_dispatch`, its queue under `<name>_queue`,
 * `<name>_cv` and `<name>_hb`, the CS state under `volatile` and the
 * recordings under `recordings`. Safe for concurrent use.
 */
class Blackboard {
    private val lock = SyncLock()
    private val map = HashMap<String, Any?>()

    operator fun get(key: String): Any? = lock.locked { map[key] }

    operator fun set(key: String, value: Any?) {
        lock.locked { map[key] = value }
    }

    operator fun contains(key: String): Boolean = lock.locked { key in map }

    fun remove(key: String): Any? = lock.locked { map.remove(key) }

    /** Sets [key] to [create]'s value unless it is already set; returns the value. */
    fun <T> getOrPut(key: String, create: () -> T): T = lock.locked {
        @Suppress("UNCHECKED_CAST")
        if (key in map) map[key] as T else create().also { map[key] = it }
    }

    /**
     * Replaces [key]'s value with [fn] of the old one (null if unset),
     * atomically. [fn] must not call back into the blackboard.
     */
    fun update(key: String, fn: (Any?) -> Any?): Any? = lock.locked {
        fn(map[key]).also { map[key] = it }
    }
}

/**
 * A condition variable for coroutines (the reference's `<name>_cv`):
 * [notifyAll] wakes every waiter, from any thread. Read [generation]
 * before checking the condition, then [await] it, so a notify in
 * between is never lost.
 */
class Condition {
    private val lock = SyncLock()
    private var gen = 0L
    private var waiters = ArrayList<CompletableDeferred<Unit>>()

    val generation: Long get() = lock.locked { gen }

    /** Suspends until a notify after [seen]. */
    suspend fun await(seen: Long = generation) {
        val d = lock.locked {
            if (gen != seen) null else CompletableDeferred<Unit>().also { waiters.add(it) }
        } ?: return
        d.await()
    }

    /** As [await], giving up after [timeoutMs]; false on timeout. */
    suspend fun awaitFor(timeoutMs: Long, seen: Long = generation): Boolean =
        withTimeoutOrNull(timeoutMs) { await(seen) } != null

    /** Java sees it as `signalAll()`: `notifyAll` is final on java.lang.Object. */
    @kotlin.jvm.JvmName("signalAll")
    fun notifyAll() {
        val w = lock.locked {
            gen++
            waiters.also { waiters = ArrayList() }
        }
        for (d in w) d.complete(Unit)
    }
}

// -- events -----------------------------------------------------------------

/**
 * One unit of work (spec core.md#lifecycle): the reference's `Event`.
 * An event is constructed as `(eventId, blackboard)` by its [EventType];
 * [dispatch] does the work in its own coroutine, and when it returns
 * [finish] runs with the same arguments and decides what happens next.
 *
 * If [dispatch] throws, the event is released and [finish] is not
 * called; if [finish] throws, the error is logged and the dispatch
 * carries on (spec core.md#errors). Blocking calls belong in
 * `withContext(Dispatchers.IO)` (or use `BlockingEvent` on the JVM).
 */
abstract class Event(val eventId: Int, val blackboard: Blackboard?) {
    /** The dispatch the event runs on; set when it is dispatched. */
    @Volatile
    var eventDispatch: EventDispatch? = null

    /** Set when [dispatch] threw: [finish] is then skipped. */
    @Volatile
    var dispatchFailed: Boolean = false

    fun getId(): Int = eventId

    /** The work. Its return value is the duration quote on a sim clock, ignored elsewhere. */
    abstract suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any?

    abstract suspend fun finish(ed: EventDispatch, args: List<Any?>)
}

/** The reference's `CommonEvent`: an [Event] whose type takes at least one token. */
abstract class CommonEvent(eventId: Int, blackboard: Blackboard?) : Event(eventId, blackboard)

/** Constructs an event (the reference's `cls(event_id, blackboard)`); a Java constructor reference fits. */
fun interface EventConstructor<out E : Event> {
    fun create(eventId: Int, blackboard: Blackboard): E
}

/** What [EventType.deserialize] returns: the constructor arguments and the dispatch arguments. */
data class Deserialized(val eventId: Int, val blackboard: Blackboard, val args: List<Any?>)

/**
 * What the blackboard keeps under an event's name: the event's class,
 * as Kotlin can hold it. [deserialize] is the reference's static
 * `deserialize(ed, blackboard, tokens)`; [new] calls the constructor.
 * Usually an event's companion object:
 *
 * ```
 * class Greet(id: Int, bb: Blackboard) : CommonEvent(id, bb) {
 *     companion object : EventType<Greet>(::Greet)
 *     ...
 * }
 * blackboard["Greet"] = Greet
 * ```
 */
open class EventType<out E : Event>(private val constructor: EventConstructor<E>) {
    /** Reserves an id and keeps every token as a dispatch argument; rejects an item with no tokens. */
    open fun deserialize(ed: EventDispatch, blackboard: Blackboard, tokens: List<Any?>): Deserialized {
        require(tokens.isNotEmpty()) { "not enough tokens" }
        return Deserialized(ed.reserveEventId(), blackboard, tokens)
    }

    fun new(eventId: Int, blackboard: Blackboard): E = constructor.create(eventId, blackboard)
}

/** The name an event's records carry: its class name. */
fun eventNameOf(event: Event): String = event::class.simpleName ?: "Event"

// -- logging and the stress seam ----------------------------------------------

/** Log levels for [Logger]. */
enum class Level { DEBUG, WARN, ERROR }

/** Where a dispatch reports failures. */
fun interface Logger {
    fun log(level: Level, message: String, error: Throwable?)

    companion object {
        /** Prints warnings and errors. */
        val Default: Logger = Logger { level, message, error ->
            if (level != Level.DEBUG) println("eventdispatch $level: $message" + (error?.let { ": $it" } ?: ""))
        }

        /** Logs nothing. */
        val Discard: Logger = Logger { _, _, _ -> }
    }
}

/**
 * The seam stress testing injects delays through: [hook] is called
 * wherever work moves between coroutines -- an event's dispatch and
 * finish, a composite semaphore's acquire and release, the CS gate
 * ("gate", "gate.wait", "gate.open") and a CSWait's cleanup
 * ("cswait.cleanup"). Delays there must never change an outcome.
 * Leave it null otherwise.
 */
object Handoff {
    @Volatile
    var hook: (suspend (site: String) -> Unit)? = null

    internal suspend fun at(site: String) {
        hook?.invoke(site)
    }
}

// -- the root of the trunk ------------------------------------------------------

/**
 * The root level (spec trunk.md#eventdispatch): the reference's
 * `EventDispatch(blackboard, ed_id)`. [dispatch] starts the event in its
 * own coroutine; when its dispatch returns, [dispatchFinish] calls
 * finish (unless dispatch failed) and releases the event id. While
 * [dispatchSwitch] is off, [dispatch] refuses (throws).
 *
 * Every level is open: subclass it and override only the hooks you need.
 */
open class EventDispatch @kotlin.jvm.JvmOverloads constructor(
    blackboard: Blackboard? = null,
    edId: String? = null,
    context: CoroutineContext = Dispatchers.Default,
) {
    val blackboard: Blackboard? = blackboard
    val edId: String? = edId

    /** The dispatch switch (spec core.md#dispatch-switch). */
    @Volatile
    var dispatchSwitch: Boolean = true

    @Volatile
    var logger: Logger = Logger.Default

    /** Where events and the drain loop run. */
    protected val scope: CoroutineScope = CoroutineScope(SupervisorJob() + context)

    private val registryLock = SyncLock()
    private val registry = HashMap<Int, Job>()
    private val idLock = SyncLock()
    private val idPool = ArrayList<Int>()
    private var idCount = 0

    init {
        if (blackboard != null && edId != null) blackboard[edId] = this // register self
    }

    /** Live events by id (the reference's thread_registry). A copy. */
    val threadRegistry: Map<Int, Job> get() = registryLock.locked { HashMap(registry) }

    /** Events dispatched whose finish has not returned. Never blocks. */
    val liveEvents: Int get() = registryLock.locked { registry.size }

    /** @suppress Registers a live event (levels that run finishes themselves). */
    protected fun registerLive(eventId: Int, job: Job) {
        registryLock.locked { registry[eventId] = job }
    }

    /** @suppress */
    protected fun unregisterLive(eventId: Int) {
        registryLock.locked { registry.remove(eventId) }
    }

    /** An id unique among live events; recycled. */
    open fun reserveEventId(): Int = idLock.locked {
        if (idPool.isNotEmpty()) idPool.removeAt(idPool.size - 1) else idCount++
    }

    open fun releaseEventId(eventId: Int) {
        idLock.locked { idPool.add(eventId) }
    }

    /** Runs [event]'s dispatch in its own coroutine, then [dispatchFinish]. Throws while the switch is off. */
    open fun dispatch(event: Event, args: List<Any?>) {
        check(dispatchSwitch) { "dispatch switch is off" }
        event.eventDispatch = this
        val job = scope.launch(start = CoroutineStart.LAZY) {
            Handoff.at("dispatch")
            event.dispatchFailed = false
            try {
                event.dispatch(this@EventDispatch, args)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                event.dispatchFailed = true
                logException("dispatch", event, e)
            }
            Handoff.at("finish")
            dispatchFinish(event, args)
        }
        registerLive(event.getId(), job)
        job.start()
    }

    /** Calls finish unless dispatch failed; then unregisters the event and releases its id. */
    open suspend fun dispatchFinish(event: Event, args: List<Any?>) {
        val id = event.getId()
        try {
            if (event.dispatchFailed) return
            event.finish(this, args)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            logException("finish", event, e)
        } finally {
            unregisterLive(id)
            releaseEventId(id)
        }
    }

    /** Cancels every event still running, and the drain loop. */
    open fun close() {
        scope.cancel()
    }

    fun logException(stage: String, event: Event, e: Throwable) {
        logger.log(Level.ERROR, "${edId ?: this::class.simpleName}: $stage ${eventNameOf(event)}@${event.getId()} raised", e)
    }

    fun internalLog(message: String) {
        logger.log(Level.DEBUG, "${edId ?: this::class.simpleName}: $message", null)
    }

    fun log(vararg args: Any?) {
        logger.log(Level.DEBUG, args.joinToString(" "), null)
    }
}
