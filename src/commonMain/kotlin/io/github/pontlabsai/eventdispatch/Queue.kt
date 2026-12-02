package io.github.pontlabsai.eventdispatch

import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch

/** Queue-level event ids cycle modulo this (spec queue.md#event-ids). */
const val MAX_EVENT_ID: Int = 30000

/**
 * The list under `<name>_queue`: producers append items from any
 * thread, then notify `<name>_cv`.
 */
class BlackboardQueue {
    private val lock = SyncLock()
    private val items = ArrayList<Item>()

    fun add(vararg items: Item) {
        lock.locked { this.items.addAll(items) }
    }

    fun addAll(items: Collection<Item>) {
        lock.locked { this.items.addAll(items) }
    }

    /** Takes everything queued, in order. */
    fun takeAll(): List<Item> = lock.locked { ArrayList(items).also { items.clear() } }

    /** Takes the items [pick] chooses, in order; the rest stay queued. */
    fun takeIf(pick: (Item) -> Boolean): List<Item> = lock.locked {
        val taken = items.filter(pick)
        items.removeAll { pick(it) }
        taken
    }

    /** A copy of what is queued. */
    fun snapshot(): List<Item> = lock.locked { ArrayList(items) }

    val size: Int get() = lock.locked { items.size }

    fun isEmpty(): Boolean = size == 0
}

/**
 * The queue level (spec trunk.md#blackboardqueuecved): the reference's
 * `BlackboardQueueCVED(blackboard, name)`. Producers append items to
 * `blackboard["<name>_queue"]` and notify `blackboard["<name>_cv"]` (or
 * call [enqueue]); [run] drains the whole queue on each wake.
 *
 * Hooks, for subclasses and branches: [idle], [priorCb] (false closes
 * the gate this cycle), [drain], [doDispatch], [postCb], [afterDrain].
 * [enqueue], [start] and [stop] are plain functions, safe to call from
 * any thread (a camera callback, Java code).
 */
open class BlackboardQueueCVED @kotlin.jvm.JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : EventDispatch(blackboard, name + "_dispatch", context) {
    lateinit var name: String
        private set
    lateinit var hbKey: String
        private set
    lateinit var cvName: String
        private set
    lateinit var queueName: String
        private set

    private val idLock = SyncLock()
    private var eventIdMax = 0
    private val startLock = SyncLock()
    private var running: Job? = null

    init {
        @Suppress("LeakingThis")
        registerBlackboardAssets(blackboard, name)
    }

    /** Creates (if absent) `<name>_hb`, `<name>_cv` and `<name>_queue`. Levels add their own. */
    open fun registerBlackboardAssets(blackboard: Blackboard, name: String) {
        this.name = name
        hbKey = name + "_hb"
        blackboard.getOrPut(hbKey) { true }
        cvName = name + "_cv"
        blackboard.getOrPut(cvName) { Condition() }
        queueName = name + "_queue"
        blackboard.getOrPut(queueName) { BlackboardQueue() }
    }

    /** `<name>_queue`. */
    val queue: BlackboardQueue get() = blackboard!![queueName] as BlackboardQueue

    /** `<name>_cv`. */
    val cv: Condition get() = blackboard!![cvName] as Condition

    /** Ids cycle modulo [MAX_EVENT_ID]. */
    override fun reserveEventId(): Int = idLock.locked {
        eventIdMax.also { eventIdMax = (eventIdMax + 1) % MAX_EVENT_ID }
    }

    override fun releaseEventId(eventId: Int) {}

    // -- hooks --------------------------------------------------------------

    /** True when there is no work, so [run] may wait. */
    open suspend fun idle(blackboard: Blackboard): Boolean = (blackboard[queueName] as BlackboardQueue).isEmpty()

    /** Before each drain; returning false closes the gate for this cycle. */
    open suspend fun priorCb(blackboard: Blackboard): Boolean = true

    /** Takes every queued item, in order, and passes each to [doDispatch]. */
    open suspend fun drain(blackboard: Blackboard) {
        val q = blackboard[queueName] as BlackboardQueue
        while (true) {
            val batch = q.takeAll()
            if (batch.isEmpty()) return
            for (it in batch) {
                if (!doDispatch(blackboard, it)) internalLog("failed dispatching $it")
            }
        }
    }

    /** Deserializes, constructs and dispatches one item; false (logged) on any failure. */
    open suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean = queueDoDispatch(blackboard, item)

    /** The queue level's [doDispatch], which no override replaces: levels call it to dispatch threaded. */
    protected fun queueDoDispatch(blackboard: Blackboard, item: Item): Boolean {
        try {
            require(item.isNotEmpty()) { "empty item" }
            val type = blackboard[item[0] as? String ?: throw IllegalArgumentException("item name ${item[0]} is not a string")]
                as? EventType<*> ?: throw IllegalArgumentException("no event type registered as ${item[0]}")
            val d = type.deserialize(this, blackboard, item.drop(1))
            dispatch(type.new(d.eventId, d.blackboard), d.args)
            return true
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            logger.log(Level.WARN, "$edId: failed dispatch $item", e)
            return false
        }
    }

    /** After the drain, in the same cycle. */
    open suspend fun postCb(blackboard: Blackboard) {}

    /** Once per cycle, after the drain; [gateOpen] is [priorCb]'s verdict. */
    open suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) {}

    // -- the drain loop -------------------------------------------------------

    private fun hb(blackboard: Blackboard): Boolean = blackboard[hbKey] == true

    /**
     * The drain loop: wait while [idle], then one cycle -- [priorCb], and
     * if the gate is open [drain] and [postCb] -- then [afterDrain].
     * Returns once `<name>_hb` is false and there is no work left.
     */
    open suspend fun run(blackboard: Blackboard, prefix: String? = null) {
        val cv = blackboard[cvName] as Condition
        while (hb(blackboard)) {
            while (true) {
                val seen = cv.generation
                if (!(hb(blackboard) && idle(blackboard))) break
                cv.await(seen)
            }
            if (idle(blackboard)) break // woken by the shutdown, with no work left
            val gateOpen = priorCb(blackboard)
            if (gateOpen) {
                drain(blackboard)
                postCb(blackboard)
            }
            afterDrain(blackboard, gateOpen)
        }
    }

    // -- conveniences -----------------------------------------------------------

    /** Appends items to `<name>_queue` and notifies `<name>_cv`. Never blocks; safe from any thread. */
    fun enqueue(vararg items: Item) {
        if (items.isEmpty()) return
        queue.add(*items)
        cv.notifyAll()
    }

    /** Appends items in one batch. */
    fun enqueueAll(items: List<Item>) = enqueue(*items.toTypedArray())

    /** Wakes [run] to look at [idle] and the gate again. Java sees it as `wake()`: `notify` is final on java.lang.Object. */
    @kotlin.jvm.JvmName("wake")
    fun notify() = cv.notifyAll()

    /** Items queued and not yet drained. Never blocks. */
    val queueLength: Int get() = queue.size

    /** Runs [run] in a coroutine (once); returns its job. */
    fun start(): Job = startLock.locked {
        val r = running
        if (r != null) {
            r
        } else {
            blackboard!![hbKey] = true
            scope.launch {
                try {
                    run(blackboard!!)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    logger.log(Level.ERROR, "$edId: run failed", e)
                }
            }.also { running = it }
        }
    }

    /** Sets `<name>_hb` false and wakes [run], which returns once idle. Events are not interrupted (see [close]). */
    fun stop() {
        blackboard!![hbKey] = false
        notify()
    }

    /** Waits until [run] has returned. */
    suspend fun join() {
        startLock.locked { running }?.join()
    }
}
