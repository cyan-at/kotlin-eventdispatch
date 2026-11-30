package io.github.pontlabsai.eventdispatch

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred

/** The round counter wraps here (spec cs.md#rounds). */
internal const val ROLLOVER = 100

/** Thrown by [CompositeSemaphore.acquire] when the right is already waiting. */
class RightWaitingException(id: String) : IllegalStateException("right is already waiting: $id")

/**
 * Releases every waiting right once each of its lefts has been
 * released in the current round (spec cs.md#composite-semaphore).
 *
 * The cut point: a right that acquires before a round completes is
 * released by it; one that acquires after waits for the next round.
 * Released rights are forgotten, so an identifier may acquire again.
 */
class CompositeSemaphore(lefts: Collection<String>) {
    private class Right {
        val done = CompletableDeferred<Any?>()
    }

    // left side
    private val leftLock = SyncLock()
    private val counters = HashMap<String, Int>()
    private var tick = 1
    private var keyCount: Int
    private var inRound = false
    private var roundDone = CompletableDeferred<Unit>()

    // right side
    private val rightLock = SyncLock()
    private var rights = HashMap<String, Right>()

    /** CSWaits using this semaphore; guarded by the dispatcher's CS lock. */
    internal var users = 0

    init {
        for (l in lefts) counters[l] = 0
        keyCount = counters.size
    }

    /** Advances [k]'s counter to this round; false if already released this round. */
    private fun tickLeft(k: String): Boolean {
        val v = counters.getValue(k)
        return when {
            tick > v -> { counters[k] = v + 1; true }
            tick < v -> { counters[k] = 0; true } // the round counter wrapped
            else -> false
        }
    }

    /**
     * Releases left [k] for the current round. If that completes the
     * round, every waiting right is released with [status] (1 if null)
     * and a new round begins. A key that is not a left does nothing.
     */
    suspend fun release(k: String, status: Any? = null) {
        Handoff.at("semaphore.release")
        releaseNow(k, status)
    }

    internal fun releaseNow(k: String, status: Any?) {
        val (taken, st, finished) = leftLock.locked {
            if (k !in counters || !tickLeft(k)) return@locked Triple(null, null, null)
            inRound = true
            if (keyCount > 0) keyCount--
            if (keyCount > 0) return@locked Triple(null, null, null)
            // take exactly the rights waiting now, O(1)
            val taken = rightLock.locked { rights.also { rights = HashMap() } }
            tick = (tick + 1) % ROLLOVER
            keyCount = counters.size
            inRound = false
            val finished = roundDone.also { roundDone = CompletableDeferred() }
            Triple(taken, status ?: 1, finished)
        }
        taken?.values?.forEach { it.done.complete(st) }
        finished?.complete(Unit)
    }

    /**
     * Registers the right [id] and suspends until a round releases it,
     * returning the round's status. [onRegistered], if given, runs once
     * the right is waiting: a round that completes after it releases
     * this right.
     */
    suspend fun acquire(id: String, onRegistered: (suspend () -> Unit)? = null): Any? {
        Handoff.at("semaphore.acquire")
        val right = rightLock.locked {
            if (id in rights) throw RightWaitingException(id)
            Right().also { rights[id] = it }
        }
        try {
            onRegistered?.invoke()
            return right.done.await()
        } catch (e: CancellationException) {
            rightLock.locked { if (rights[id] === right) rights.remove(id) }
            throw e
        }
    }

    /** Whether the right [id] is waiting. */
    fun waiting(id: String): Boolean = rightLock.locked { id in rights }

    /** Releases every waiting right with [status], without a round (clearing CS waits). */
    internal fun releaseAll(status: Any?) {
        val taken = rightLock.locked { rights.also { rights = HashMap() } }
        taken.values.forEach { it.done.complete(status) }
    }

    /** Adds a left; if a round is in progress, waits for it to end. */
    suspend fun addLeft(k: String) = betweenRounds {
        if (k !in counters) {
            counters[k] = ((tick - 1) % ROLLOVER + ROLLOVER) % ROLLOVER
            keyCount++
        }
    }

    /** Removes a left (a key that is not a left does nothing); waits for a round in progress. */
    suspend fun clearLeft(k: String) = betweenRounds {
        if (counters.remove(k) != null) keyCount--
    }

    private suspend fun betweenRounds(change: () -> Unit) {
        while (true) {
            val wait = leftLock.locked { if (inRound) roundDone else { change(); null } } ?: return
            wait.await()
        }
    }
}
