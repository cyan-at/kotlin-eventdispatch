package io.github.pontlabsai.eventdispatch

import kotlinx.coroutines.channels.Channel

/** The status a cleared CS wait is released with; its CSWait enqueues nothing (spec cs.md#clear). */
const val CLEARED_STATUS: Int = -1

/**
 * Normalizes a lefts string: split on ",", deduplicated, sorted. The
 * identifier is the normalized lefts joined with "," (spec cs.md#lefts).
 */
fun parseLefts(s: String): Pair<List<String>, String> {
    val lefts = s.split(",").distinct().sorted()
    return lefts to lefts.joinToString(",")
}

/** A dispatcher's CS registry. One lock guards it all. */
internal class CsState {
    val lock = SyncLock()
    val registry = HashMap<String, CompositeSemaphore>() // left -> semaphore
    val ids = HashSet<String>()                          // identifiers of live CSWaits
    val pending = HashMap<String, Int>()                 // dispatched CSWaits not yet waiting
    val changed = Channel<Unit>(Channel.CONFLATED)       // a CSWait registered

    /** Counts one CSWait on [identifier] as waiting (or as never going to), and wakes the gate. */
    fun registered(identifier: String) {
        lock.locked {
            val n = pending[identifier] ?: 0
            if (n <= 1) pending.remove(identifier) else pending[identifier] = n - 1
        }
        changed.trySend(Unit)
    }

    /**
     * The CS gate (spec queue.md#cs-gate): dispatch this batch's
     * accepted CSWaits, reject overlapping ones, and suspend until every
     * accepted CSWait is waiting on its semaphore. Returns the rest of
     * the batch, to drain.
     */
    suspend fun gate(d: Dispatcher, batch: List<Item>): List<Item> {
        Handoff.at("gate")
        val accepted = ArrayList<Pair<Item, String>>()
        val rest = ArrayList<Item>()
        val claimed = HashSet<String>()  // lefts of CSWaits accepted in this batch
        val batchIds = HashSet<String>() // their identifiers
        lock.locked {
            for (item in batch) {
                if (item.isEmpty() || item[0] != "CSWait") {
                    rest.add(item)
                    continue
                }
                val lefts = item.getOrNull(1) as? String
                if (lefts == null) {
                    d.warn("malformed CSWait $item")
                    continue
                }
                val (ls, identifier) = parseLefts(lefts)
                when {
                    identifier in ids || identifier in batchIds -> Unit // exactly the same lefts: joins
                    ls.any { it in registry || it in claimed } -> {
                        d.warn("CSWait $identifier overlaps a live CSWait, rejected")
                        continue
                    }
                    else -> {
                        claimed.addAll(ls)
                        batchIds.add(identifier)
                    }
                }
                accepted.add(item to identifier)
            }
        }
        for ((item, identifier) in accepted) {
            lock.locked { pending[identifier] = (pending[identifier] ?: 0) + 1 }
            if (!d.dispatchItem(item)) registered(identifier) // never started: never waits
        }
        // suspend until every CSWait this batch dispatched is waiting on
        // its semaphore (or has failed): only then may a CSRelease run
        Handoff.at("gate.wait")
        val expected = accepted.map { it.second }
        while (lock.locked { expected.any { (pending[it] ?: 0) > 0 } }) changed.receive()
        Handoff.at("gate.open")
        return rest
    }
}

/** Releases the waiting CSWaits with [CLEARED_STATUS]: all, or those on left [key]'s semaphore. */
fun Dispatcher.clearCSWaits(key: String? = null) {
    val s = cs ?: return
    s.lock.locked {
        val done = HashSet<CompositeSemaphore>()
        for ((left, sem) in s.registry) {
            if ((key != null && left != key) || !done.add(sem)) continue
            sem.releaseAll(CLEARED_STATUS)
        }
    }
}

/** The composite semaphore registered for [left], if any. */
fun Dispatcher.semaphore(left: String): CompositeSemaphore? = cs?.let { s -> s.lock.locked { s.registry[left] } }

/**
 * Holds a pending item until every one of its lefts has been released
 * (spec cs.md#cswait). Item: `["CSWait", lefts, requester, <pending item...>]`.
 */
class CSWait : Event {
    private var state: CsState? = null
    private var lefts: List<String> = emptyList()
    private var identifier = ""
    private var sem: CompositeSemaphore? = null
    private var status: Any? = null
    private var using = false
    private var cleaned = false
    private var signalled = false

    override suspend fun dispatch(env: Env, args: List<Any?>) {
        val s = env.dispatcher.cs ?: throw IllegalStateException("dispatcher has no CS (withCS = true)")
        state = s
        try {
            require(args.size >= 2) { "CSWait: want lefts, requester, pending item" }
            val raw = args[0] as? String ?: throw IllegalArgumentException("CSWait: lefts ${args[0]} is not a string")
            val (ls, id) = parseLefts(raw)
            lefts = ls
            identifier = id
            val requester = args[1].toString()
            val joined = s.lock.locked {
                val semaphore = if (id in s.ids) {
                    s.registry.getValue(ls[0])
                } else {
                    CompositeSemaphore(ls).also { created ->
                        s.ids.add(id)
                        for (l in ls) s.registry[l] = created
                    }
                }
                // created or joined: hold a share until cleanup
                semaphore.users++
                using = true
                semaphore
            }
            sem = joined
            try {
                status = joined.acquire(requester) { signal() }
            } catch (e: Throwable) {
                cleanup()
                throw e
            }
        } finally {
            signal() // however dispatch ends, the gate must not wait for it
        }
    }

    private fun signal() {
        if (signalled) return
        signalled = true
        state?.registered(identifier)
    }

    /** Gives back this CSWait's share (once); the last user removes the registration. */
    private suspend fun cleanup() {
        if (cleaned || !using) return
        cleaned = true
        Handoff.at("cswait.cleanup")
        val s = state ?: return
        val semaphore = sem ?: return
        s.lock.locked {
            semaphore.users--
            if (semaphore.users > 0) return@locked // a later CSWait still uses it
            val owned = s.registry[lefts[0]] === semaphore
            for (l in lefts) if (s.registry[l] === semaphore) s.registry.remove(l)
            if (owned) s.ids.remove(identifier)
        }
    }

    override suspend fun finish(env: Env, args: List<Any?>) {
        cleanup()
        if (status == CLEARED_STATUS) return
        env.enqueue(args.drop(2))
    }
}

/** Releases lefts (spec cs.md#csrelease). Item: `["CSRelease", lefts, <unused>, status]`. */
class CSRelease : Event {
    override suspend fun dispatch(env: Env, args: List<Any?>) {
        val s = env.dispatcher.cs ?: throw IllegalStateException("dispatcher has no CS (withCS = true)")
        require(args.size == 3) { "CSRelease: want 3 arguments, got ${args.size}" }
        val raw = args[0] as? String ?: throw IllegalArgumentException("CSRelease: lefts ${args[0]} is not a string")
        val status = asInt(args[2])
        Handoff.at("semaphore.release")
        val (ls, _) = parseLefts(raw)
        s.lock.locked {
            for (l in ls) s.registry[l]?.releaseNow(l, status)
        }
    }

    override suspend fun finish(env: Env, args: List<Any?>) {}
}

private fun asInt(v: Any?): Int = when (v) {
    is Int -> v
    is Long -> v.toInt()
    is Number -> v.toDouble().let { d ->
        require(d == kotlin.math.floor(d)) { "CSRelease: status $v is not an integer" }
        d.toInt()
    }
    else -> throw IllegalArgumentException("CSRelease: status $v is not a number")
}
