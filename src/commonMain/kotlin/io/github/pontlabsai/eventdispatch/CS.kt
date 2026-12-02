package io.github.pontlabsai.eventdispatch

import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.Dispatchers

/** The status a cleared CS wait is released with; its CSWait enqueues nothing (spec cs.md#clear). */
const val CLEARED_STATUS: Int = -1

/** The blackboard key of the CS state (the reference's `volatile`). */
const val VOLATILE_KEY: String = "volatile"

/**
 * Normalizes a lefts string: split on ",", deduplicated, sorted. The
 * identifier is the normalized lefts joined with "," (spec cs.md#lefts).
 */
fun parseLefts(s: String): Pair<List<String>, String> {
    val lefts = s.split(",").distinct().sorted()
    return lefts to lefts.joinToString(",")
}

/**
 * The CS registry, kept on the blackboard under `volatile` and shared
 * by every CS dispatch on that blackboard (the reference's cs_registry,
 * cs_set, cs_pending and cs_cv). One lock guards it all.
 */
class CsState {
    internal val lock = SyncLock()
    internal val csRegistry = HashMap<String, CompositeSemaphore>() // left -> semaphore
    internal val csSet = HashSet<String>()                          // identifiers of live CSWaits
    internal val csPending = HashMap<String, Int>()                 // dispatched CSWaits not yet waiting
    internal val users = HashMap<CompositeSemaphore, Int>()

    /** Notified whenever a CSWait registers. */
    val csCv = Condition()

    /** Counts one CSWait on [identifier] as waiting (or as never going to), and wakes waiters. */
    fun registered(identifier: String) {
        lock.locked {
            val n = csPending[identifier] ?: 0
            if (n <= 1) csPending.remove(identifier) else csPending[identifier] = n - 1
        }
        csCv.notifyAll()
    }

    /** Whether any of these identifiers has a CSWait not yet waiting. */
    fun outstanding(ids: Iterable<String>): Boolean = lock.locked { ids.any { (csPending[it] ?: 0) > 0 } }

    /** The composite semaphore registered for [left], if any. */
    fun semaphore(left: String): CompositeSemaphore? = lock.locked { csRegistry[left] }
}

/** The CS state on a blackboard, created if absent. */
fun volatileOf(blackboard: Blackboard): CsState = blackboard.getOrPut(VOLATILE_KEY) { CsState() }

/**
 * The CS level (spec trunk.md#csbqcved): the reference's
 * `CSBQCVED(blackboard, name)`. Its [priorCb] is the CS gate. Registers
 * `CSWait` and `CSRelease` on the blackboard if they are absent.
 */
open class CSBQCVED @kotlin.jvm.JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : BlackboardQueueCVED(blackboard, name, context) {
    override fun registerBlackboardAssets(blackboard: Blackboard, name: String) {
        super.registerBlackboardAssets(blackboard, name)
        volatileOf(blackboard)
        blackboard.getOrPut("CSWait") { CSWait }
        blackboard.getOrPut("CSRelease") { CSRelease }
    }

    /**
     * The CS partition (the reference's `_dispatch_cs_waits`): takes this
     * cycle's CSWaits out of the queue, rejects overlapping ones, and
     * dispatches the rest on the threaded vehicle (the queue level's
     * doDispatch, never an override). Returns the accepted identifiers.
     */
    open fun dispatchCsWaits(blackboard: Blackboard): List<String> {
        val s = volatileOf(blackboard)
        val waits = (blackboard[queueName] as BlackboardQueue).takeIf { it.isNotEmpty() && it[0] == "CSWait" }
        val accepted = ArrayList<Pair<Item, String>>()
        val claimed = HashSet<String>()  // lefts of CSWaits accepted in this batch
        val batchIds = HashSet<String>() // their identifiers
        s.lock.locked {
            for (it in waits) {
                val raw = it.getOrNull(1) as? String
                if (raw == null) {
                    internalLog("malformed CSWait $it")
                    continue
                }
                val (lefts, identifier) = parseLefts(raw)
                when {
                    identifier in s.csSet || identifier in batchIds -> Unit // exactly the same lefts: joins
                    lefts.any { l -> l in s.csRegistry || l in claimed } -> {
                        internalLog("left overlap caught, rejecting CSWait $identifier")
                        continue
                    }
                    else -> {
                        claimed.addAll(lefts)
                        batchIds.add(identifier)
                    }
                }
                accepted.add(it to identifier)
            }
            for ((_, id) in accepted) s.csPending[id] = (s.csPending[id] ?: 0) + 1
        }
        for ((it, id) in accepted) {
            if (!queueDoDispatch(blackboard, it)) s.registered(id) // never started: never registers
        }
        return accepted.map { it.second }
    }

    /**
     * The CS gate: this cycle's CSWaits dispatch first, and the rest of
     * the queue waits until every accepted one is waiting on its semaphore.
     */
    override suspend fun priorCb(blackboard: Blackboard): Boolean {
        Handoff.at("gate")
        val ids = dispatchCsWaits(blackboard)
        Handoff.at("gate.wait")
        val s = volatileOf(blackboard)
        while (true) {
            val seen = s.csCv.generation
            if (!s.outstanding(ids)) break
            s.csCv.await(seen)
        }
        Handoff.at("gate.open")
        return true
    }

    /** Releases waiting CSWaits with [CLEARED_STATUS]: all, or those on left [key]'s semaphore. */
    open fun clearCsWaits(blackboard: Blackboard, key: String? = null) {
        val s = volatileOf(blackboard)
        val sems = s.lock.locked {
            s.csRegistry.filterKeys { key == null || it == key }.values.toSet()
        }
        for (sem in sems) sem.releaseAll(CLEARED_STATUS)
    }

    /** The composite semaphore registered for [left], if any. */
    fun semaphore(left: String): CompositeSemaphore? = volatileOf(blackboard!!).semaphore(left)
}

private fun csOf(ed: EventDispatch): CsState =
    ed.blackboard?.get(VOLATILE_KEY) as? CsState ?: throw IllegalStateException("this dispatch has no CS (a CSBQCVED level)")

/**
 * Holds a pending item until every one of its lefts has been released
 * (spec cs.md#cswait). Item: `["CSWait", lefts, requester, <pending item...>]`.
 */
class CSWait(eventId: Int, blackboard: Blackboard?) : CommonEvent(eventId, blackboard) {
    companion object : EventType<CSWait>(::CSWait)

    private var state: CsState? = null
    private var lefts: List<String> = emptyList()
    private var identifier = ""
    private var sem: CompositeSemaphore? = null
    private var status: Any? = null
    private var cleaned = false
    private var signalled = false

    override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
        val s = csOf(ed)
        state = s
        try {
            require(args.size >= 2) { "CSWait: want lefts, requester, pending item" }
            val raw = args[0] as? String ?: throw IllegalArgumentException("CSWait: lefts ${args[0]} is not a string")
            val (ls, id) = parseLefts(raw)
            lefts = ls
            identifier = id
            val requester = args[1].toString()
            // join or create, in one step; take a share until cleanup
            val semaphore = s.lock.locked {
                val existing = if (id in s.csSet) s.csRegistry[ls[0]] else null
                (existing ?: CompositeSemaphore(ls).also { created ->
                    s.csSet.add(id)
                    for (l in ls) s.csRegistry[l] = created
                }).also { s.users[it] = (s.users[it] ?: 0) + 1 }
            }
            sem = semaphore
            try {
                status = semaphore.acquire(requester) { signal(ed) }
            } catch (e: Throwable) {
                cleanup()
                throw e
            }
        } finally {
            signal(ed) // however dispatch ends, the gate must not wait for it
        }
        return null
    }

    private fun signal(ed: EventDispatch) {
        if (signalled) return
        signalled = true
        state?.registered(identifier)
        (ed as? BlackboardQueueCVED)?.notify()
    }

    /** Gives back this CSWait's share (once); the last user removes the registration. */
    private suspend fun cleanup() {
        val s = state ?: return
        val semaphore = sem ?: return
        if (cleaned) return
        cleaned = true
        Handoff.at("cswait.cleanup")
        s.lock.locked {
            val n = (s.users[semaphore] ?: 1) - 1
            if (n > 0) {
                s.users[semaphore] = n
                return@locked // a later CSWait still uses it
            }
            s.users.remove(semaphore)
            val owned = s.csRegistry[lefts[0]] === semaphore
            for (l in lefts) if (s.csRegistry[l] === semaphore) s.csRegistry.remove(l)
            if (owned) s.csSet.remove(identifier)
        }
    }

    override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
        cleanup()
        if (status == CLEARED_STATUS) return
        (ed as BlackboardQueueCVED).enqueue(args.drop(2))
    }
}

/** Releases lefts (spec cs.md#csrelease). Item: `["CSRelease", lefts, <unused>, status]`. */
class CSRelease(eventId: Int, blackboard: Blackboard?) : CommonEvent(eventId, blackboard) {
    companion object : EventType<CSRelease>(::CSRelease)

    override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
        val s = csOf(ed)
        require(args.size == 3) { "CSRelease: want 3 arguments, got ${args.size}" }
        val raw = args[0] as? String ?: throw IllegalArgumentException("CSRelease: lefts ${args[0]} is not a string")
        val status = asInt(args[2])
        Handoff.at("semaphore.release")
        val (ls, _) = parseLefts(raw)
        val sems = s.lock.locked { ls.map { it to s.csRegistry[it] } }
        for ((l, sem) in sems) sem?.releaseNow(l, status)
        return null
    }

    override suspend fun finish(ed: EventDispatch, args: List<Any?>) {}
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
