package io.github.pontlabsai.eventdispatch

import kotlin.concurrent.Volatile
import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch

/** Queue dispatch ids wrap after this (spec queue.md#event-ids). */
internal const val MAX_EVENT_ID = 30000

/**
 * A queue dispatch (spec queue.md): producers [enqueue] items, and the
 * drain loop started by [start] drains everything queued on each wake,
 * dispatching every item in its own coroutine. With [withCS] it runs
 * the CS gate (spec queue.md#cs-gate) and provides `CSWait` and
 * `CSRelease`.
 *
 * [enqueue], [start], [stop] and [switch] are plain functions, safe to
 * call from any thread (a MediaPipe or CameraX callback, Java code).
 */
class Dispatcher(
    val name: String,
    val blackboard: Blackboard = Blackboard(),
    val registry: Registry = Registry(),
    withCS: Boolean = false,
    private val logger: Logger = Logger.Default,
    context: CoroutineContext = Dispatchers.Default,
) {
    private val inbox = Channel<List<Item>>(Channel.UNLIMITED)
    private val queued = AtomicCount()
    private val live = AtomicCount()
    private val scope = CoroutineScope(SupervisorJob() + context)
    private val startLock = SyncLock()
    private var loop: Job? = null
    private var nextId = 0 // only the drain loop touches it

    internal val cs: CsState? = if (withCS) CsState() else null

    init {
        if (withCS) {
            registry.register("CSWait") { CSWait() }
            registry.register("CSRelease") { CSRelease() }
        }
        blackboard[name + "_dispatch"] = this
    }

    /** The dispatch switch (spec core.md#dispatch-switch): while off, items are dropped. */
    @Volatile
    var switch: Boolean = true

    /** Items queued and not yet taken by the drain loop. Never blocks. */
    val queueLength: Int get() = queued.get().toInt()

    /** Events dispatched whose finish has not yet returned. Never blocks. */
    val liveEvents: Int get() = live.get().toInt()

    /** Registers [factory] under [name]. */
    fun register(name: String, deserializer: Deserializer = Deserializers.Default, factory: () -> Event) =
        registry.register(name, deserializer, factory)

    /** Appends items to the queue in one batch. Never blocks; safe from any thread. */
    fun enqueue(vararg items: Item) {
        if (items.isEmpty()) return
        queued.add(items.size.toLong())
        if (inbox.trySend(items.toList()).isFailure) queued.add(-items.size.toLong()) // stopped
    }

    /** Appends items to the queue in one batch. */
    fun enqueueAll(items: List<Item>) = enqueue(*items.toTypedArray())

    /** Starts the drain loop (once). Returns its job. */
    fun start(): Job = startLock.locked {
        loop ?: scope.launch { drainLoop() }.also { loop = it }
    }

    /**
     * Stops taking items: the drain loop ends after its current cycle.
     * Events already dispatched are not interrupted (see [close]).
     */
    fun stop() {
        inbox.close()
    }

    /** Waits until the drain loop has ended. */
    suspend fun join() {
        startLock.locked { loop }?.join()
    }

    /** Stops, and cancels every event still running. */
    fun close() {
        stop()
        scope.cancel()
    }

    // -- the drain loop ------------------------------------------------

    private suspend fun drainLoop() {
        while (true) {
            val first = inbox.receiveCatching().getOrNull() ?: return // stopped
            val batch = ArrayList<Item>(first)
            while (true) batch.addAll(inbox.tryReceive().getOrNull() ?: break)
            queued.add(-batch.size.toLong())
            val rest = cs?.let { gate(it, batch) } ?: batch
            for (item in rest) dispatchItem(item)
        }
    }

    /** The CS gate; returns the items left to drain. */
    private suspend fun gate(state: CsState, batch: List<Item>): List<Item> = state.gate(this, batch)

    /**
     * Looks up, deserializes, constructs and dispatches one item;
     * false (logged) if it fails. Only the drain loop calls it.
     */
    internal fun dispatchItem(item: Item): Boolean {
        try {
            require(item.isNotEmpty()) { "empty item" }
            val name = item[0] as? String ?: throw IllegalArgumentException("item name ${item[0]} is not a string")
            val (event, args) = registry.create(name, item.drop(1))
            val id = nextId
            nextId = (nextId + 1) % MAX_EVENT_ID
            check(switch) { "dispatch switch is off" }
            val env = Env(id, name, blackboard, this)
            live.add(1)
            scope.launch { runEvent(event, env, args) }
            return true
        } catch (e: Exception) {
            logger.log(Level.WARN, "$name: item failed: $item", e)
            return false
        }
    }

    /** Dispatch, then finish unless dispatch failed; the event is released either way. */
    private suspend fun runEvent(event: Event, env: Env, args: List<Any?>) {
        try {
            val dispatched = guard("dispatch", env) { event.dispatch(env, args) }
            Handoff.at("finish")
            if (dispatched) guard("finish", env) { event.finish(env, args) }
        } finally {
            live.add(-1)
        }
    }

    private suspend fun guard(stage: String, env: Env, block: suspend () -> Unit): Boolean = try {
        block()
        true
    } catch (e: CancellationException) {
        throw e
    } catch (e: Throwable) {
        logger.log(Level.ERROR, "$name: ${env.name}@${env.id} $stage failed", e)
        false
    }

    internal fun warn(message: String) = logger.log(Level.WARN, "$name: $message", null)
}
