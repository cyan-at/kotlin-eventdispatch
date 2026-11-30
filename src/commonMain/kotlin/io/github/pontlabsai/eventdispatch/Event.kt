package io.github.pontlabsai.eventdispatch

import kotlin.concurrent.Volatile

/** The eventdispatch specification version implemented: v0.3.x implement spec 0.3. */
const val SPEC_VERSION: String = "0.3"

/** A queue item: `[name, arg1, arg2, ...]`, as decoded from JSON. */
typealias Item = List<Any?>

/** Builds an [Item]: `item("Greet", "world")`. */
fun item(name: String, vararg args: Any?): Item = listOf(name, *args)

/**
 * One unit of work (spec core.md#lifecycle).
 *
 * [dispatch] does the work in its own coroutine; an event that
 * suspends never holds up others. When it returns, [finish] runs with
 * the same arguments and decides what happens next, typically by
 * enqueuing items through [Env.enqueue].
 *
 * If [dispatch] throws, the event is released and [finish] is not
 * called; if [finish] throws, the error is logged and the dispatcher
 * carries on (spec core.md#errors). Blocking calls belong in
 * `withContext(Dispatchers.IO)`.
 */
interface Event {
    suspend fun dispatch(env: Env, args: List<Any?>)
    suspend fun finish(env: Env, args: List<Any?>)
}

/** An event's view of the dispatcher it runs on. */
class Env internal constructor(
    /** The event's id, unique among live events on its dispatcher. */
    val id: Int,
    /** The registry name the event was dispatched under. */
    val name: String,
    val blackboard: Blackboard,
    val dispatcher: Dispatcher,
) {
    /** Appends items to the dispatcher's queue. */
    fun enqueue(vararg items: Item) = dispatcher.enqueue(*items)
}

/**
 * Turns an item's arguments (everything after the name) into the
 * event's dispatch arguments; throws to reject the item.
 */
fun interface Deserializer {
    fun deserialize(args: List<Any?>): List<Any?>
}

object Deserializers {
    /** Arguments unchanged; rejects an item with none (spec queue.md#deserialize). */
    val Default: Deserializer = Deserializer { args ->
        require(args.isNotEmpty()) { "item has no arguments" }
        args
    }

    /** Arguments unchanged; accepts an item with none. */
    val AnyArguments: Deserializer = Deserializer { it }
}

/** Maps registry names to event factories. Safe for concurrent use. */
class Registry {
    private class Registration(val factory: () -> Event, val deserializer: Deserializer)

    private val lock = SyncLock()
    private val map = HashMap<String, Registration>()

    fun register(name: String, deserializer: Deserializer = Deserializers.Default, factory: () -> Event) {
        lock.locked { map[name] = Registration(factory, deserializer) }
    }

    internal fun create(name: String, args: List<Any?>): Pair<Event, List<Any?>> {
        val reg = lock.locked { map[name] } ?: throw IllegalArgumentException("no event registered as \"$name\"")
        val dispatchArgs = reg.deserializer.deserialize(args) // reject before constructing
        return reg.factory() to dispatchArgs
    }
}

/** Log levels for [Logger]. */
enum class Level { DEBUG, WARN, ERROR }

/** Where a dispatcher reports failures. */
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
 * wherever work moves between coroutines -- before an event's finish,
 * a composite semaphore's acquire and release, the CS gate ("gate",
 * "gate.wait", "gate.open") and a CSWait's cleanup ("cswait.cleanup").
 * Delays there must never change an outcome. Leave it null otherwise.
 */
object Handoff {
    @Volatile
    var hook: (suspend (site: String) -> Unit)? = null

    internal suspend fun at(site: String) {
        hook?.invoke(site)
    }
}
