package io.github.pontlabsai.eventdispatch

import java.io.File
import kotlin.random.Random
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import org.junit.Assume.assumeTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.Parameterized

/**
 * Runs the eventdispatch-spec conformance scenarios (spec/ submodule,
 * conformance/README.md). Implemented profiles: queue, cs, sim, recording.
 *
 * System properties: spec (path, default "spec"), stress (N runs with
 * random delays at every hand-off), seed, maxdelay (ms, default 5).
 */
@OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
@RunWith(Parameterized::class)
class ConformanceTest(private val id: String, private val scenario: Map<String, Any?>) {

    companion object {
        private val specDir = File(System.getProperty("spec") ?: "spec")
        private val stress = (System.getProperty("stress") ?: "0").toInt()
        private val seed = (System.getProperty("seed") ?: "1").toLong()
        private val maxDelayMs = (System.getProperty("maxdelay") ?: "5").toLong()
        private val implemented = setOf("queue", "cs", "sim", "recording")
        private val javaBranches = setOf("queue-gate-once", "queue-routed", "cs-traced", "sim-stepped")

        private val rngLock = Any()
        private var rng = Random(seed)

        suspend fun jitter() {
            if (stress == 0) return
            val d = synchronized(rngLock) { rng.nextLong(maxDelayMs + 1) }
            delay(d)
        }

        @JvmStatic
        @Parameterized.Parameters(name = "{0}")
        fun scenarios(): List<Array<Any>> {
            val root = File(specDir, "conformance/scenarios")
            if (!root.isDirectory) return listOf(arrayOf<Any>("(no spec at $root)", emptyMap<String, Any?>()))
            if (stress > 0) Handoff.hook = { jitter() }
            return root.walkTopDown().filter { it.isFile && it.name.endsWith(".json") }
                .map { f ->
                    @Suppress("UNCHECKED_CAST")
                    val sc = toKotlin(Json.parseToJsonElement(f.readText())) as Map<String, Any?>
                    arrayOf<Any>(sc["id"] as String, sc)
                }
                .sortedBy { it[0] as String }
                .toList()
        }

        fun toKotlin(e: JsonElement): Any? = when (e) {
            is JsonNull -> null
            is JsonObject -> e.mapValues { toKotlin(it.value) }
            is JsonArray -> e.map { toKotlin(it) }
            is JsonPrimitive -> when {
                e.isString -> e.content
                e.booleanOrNull != null -> e.booleanOrNull
                else -> e.content.toDouble() // JSON numbers, as decoded elsewhere
            }
        }

        /** Canonical JSON text: numbers by value, map keys sorted. */
        fun canon(v: Any?): String = when (v) {
            null -> "null"
            is Boolean -> v.toString()
            is Number -> v.toDouble().let { d ->
                if (d == kotlin.math.floor(d) && kotlin.math.abs(d) < 1e15) d.toLong().toString() else d.toString()
            }
            is String -> JsonPrimitive(v).toString()
            is List<*> -> v.joinToString(",", "[", "]") { canon(it) }
            is Map<*, *> -> v.entries.sortedBy { it.key.toString() }
                .joinToString(",", "{", "}") { "${JsonPrimitive(it.key.toString())}:${canon(it.value)}" }
            else -> JsonPrimitive(v.toString()).toString()
        }
    }

    @Test
    fun conformance() {
        assumeTrue("no spec checkout (git submodule update --init)", scenario.isNotEmpty())
        assumeTrue("profile ${scenario["profile"]} not implemented", scenario["profile"] in implemented)
        val div = scenario["divergences"] as? Map<*, *>
        assumeTrue("listed divergence", div == null || "kotlin-eventdispatch" !in div)
        val reps = if (stress > 0) stress else 1
        for (rep in 0 until reps) {
            if (stress > 0) synchronized(rngLock) { rng = Random("$seed:$id:$rep".hashCode()) }
            val err = runBlocking {
                when {
                    scenario["unit"] == "composite_semaphore" -> UnitHarness(scenario).run()
                    scenario["dispatch"] == "core" -> CoreHarness(scenario).run()
                    else -> Harness(scenario, java = false).run()
                        // a branch is also run as written in Java, on the Blocking* levels
                        ?: if (scenario["dispatch"] in javaBranches) Harness(scenario, java = true).run()?.let { "(Java branch) $it" } else null
                }
            }
            if (err != null) throw AssertionError("$id rep $rep (seed $seed): $err")
        }
    }

    // -- fixtures (spec conformance/fixtures.md): event types on the
    // blackboard, tracing into the world kept under bb["fx_world"]

    class World {
        private val lock = Any()
        private val trace = ArrayList<Any?>()
        private val latches = HashMap<String, CompletableDeferred<Unit>>()

        fun add(vararg entry: Any?) = synchronized(lock) { trace.add(entry.toList()) }
        fun snapshot(): List<Any?> = synchronized(lock) { ArrayList(trace) }
        fun latch(key: String) = synchronized(lock) { latches.getOrPut(key) { CompletableDeferred() } }
        fun open(key: String) = latch(key).complete(Unit)
        fun openAll() = synchronized(lock) { latches.values.toList() }.forEach { it.complete(Unit) }
    }

    private fun world(bb: Blackboard?) = bb!!["fx_world"] as World

    private fun items(v: List<Any?>): Array<Item> = v.filterIsInstance<List<Any?>>().toTypedArray()

    private fun now(ed: EventDispatch) = (ed as Clocked).now

    private fun enqueue(ed: EventDispatch, list: Array<Item>) = (ed as BlackboardQueueCVED).enqueue(*list)

    private open class FxLog(id: Int, bb: Blackboard?) : CommonEvent(id, bb) {
        override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
            jitter(); (blackboard!!["fx_world"] as World).add("dispatch", args[0]); return null
        }
        override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
            jitter(); (blackboard!!["fx_world"] as World).add("finish", args[0])
        }
    }

    private fun fx(
        onDispatch: (suspend (Event, EventDispatch, List<Any?>) -> Unit)?,
        onFinish: suspend (Event, EventDispatch, List<Any?>) -> Unit,
    ) = EventType { id, bb ->
        object : CommonEvent(id, bb) {
            override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? {
                jitter(); onDispatch?.invoke(this, ed, args); return null
            }
            override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
                jitter(); onFinish(this, ed, args)
            }
        }
    }

    private fun simFx(onFinish: suspend (Event, EventDispatch, List<Any?>) -> Unit) = EventType { id, bb ->
        object : SimEvent(id, bb) {
            override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = args[1] // quotes synchronously
            override suspend fun finish(ed: EventDispatch, args: List<Any?>) {
                jitter(); onFinish(this, ed, args)
            }
        }
    }

    class FxRec(id: Int, bb: Blackboard?) : RecordingEvent(id, bb) {
        override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = args[1]
        override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? {
            jitter()
            wake = args[3] as Boolean
            (args.getOrNull(4) as? Number)?.let { actualDuration = it.toDouble() }
            return args[2]
        }
    }

    class FxRecPing(id: Int, bb: Blackboard?) : RecordingEvent(id, bb) {
        override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = 1
        override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? {
            jitter(); return "PONG"
        }
    }

    class FxRecFail(id: Int, bb: Blackboard?) : RecordingEvent(id, bb) {
        override suspend fun dispatch(ed: EventDispatch, args: List<Any?>): Any? = args[1]
        override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? {
            jitter(); throw RuntimeException("FxRecFail: run_outcome error (expected)")
        }
    }

    class FxRecWall(id: Int, bb: Blackboard?) : RecordingEvent(id, bb) {
        override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? {
            jitter(); wake = args[2] as Boolean; return args[1]
        }
    }

    class FxRecWallWait(id: Int, bb: Blackboard?) : RecordingEvent(id, bb) {
        override suspend fun runOutcome(ed: EventDispatch, args: List<Any?>): Any? {
            (blackboard!!["fx_world"] as World).add("dispatch", args[0])
            waitPreempt() // no timeout: ends only by cancel
            jitter()
            return "STOPPED"
        }
        override fun onPreempt(ed: EventDispatch): Map<String, Any?> {
            wake = false
            return mapOf("note" to "stopped")
        }
    }

    private fun blackboard(): Blackboard {
        val bb = Blackboard()
        bb["fx_world"] = World()
        val traceD: suspend (Event, EventDispatch, List<Any?>) -> Unit = { e, _, a -> world(e.blackboard).add("dispatch", a[0]) }
        val traceF: suspend (Event, EventDispatch, List<Any?>) -> Unit = { e, _, a -> world(e.blackboard).add("finish", a[0]) }
        bb["FxLog"] = fx(traceD, traceF)
        bb["FxThen"] = fx(traceD) { e, ed, a -> world(e.blackboard).add("finish", a[0]); enqueue(ed, items(a.drop(1))) }
        bb["FxId"] = fx(null) { e, _, a -> world(e.blackboard).add("id", a[0], e.getId()) }
        bb["FxFail"] = fx({ e, _, a -> world(e.blackboard).add("dispatch", a[0]); throw RuntimeException("FxFail: dispatch error (expected)") }, traceF)
        bb["FxLatch"] = fx({ e, _, a -> world(e.blackboard).add("dispatch", a[0]); world(e.blackboard).latch(a[1].toString()).await() }, traceF)
        bb["FxSwitchOff"] = fx({ e, ed, a -> world(e.blackboard).add("dispatch", a[0]); ed.dispatchSwitch = false }, traceF)
        bb["FxFinishFail"] = fx(traceD) { e, ed, a ->
            enqueue(ed, items(a.drop(1)))
            world(e.blackboard).add("finish", a[0])
            throw RuntimeException("FxFinishFail: finish error (expected)")
        }
        bb["FxSim"] = simFx { e, ed, a -> world(e.blackboard).add("finish", a[0], now(ed)); enqueue(ed, items(a.drop(2))) }
        bb["FxSimCancel"] = simFx { e, ed, a -> world(e.blackboard).add("finish", a[0], now(ed)); (ed as SimClockCSBQCVED).cancel((a[2] as Number).toInt()) }
        bb["FxSimFinishFail"] = simFx { e, ed, a ->
            world(e.blackboard).add("finish", a[0], now(ed))
            throw RuntimeException("FxSimFinishFail: finish error (expected)")
        }
        bb["FxRec"] = RecordingEventType(::FxRec)
        bb["FxRecPing"] = RecordingEventType(::FxRecPing)
        bb["FxRecFail"] = RecordingEventType(::FxRecFail)
        bb["FxRecWall"] = RecordingEventType(::FxRecWall)
        bb["FxRecWallWait"] = RecordingEventType(::FxRecWallWait)
        bb["CSWait"] = CSWait
        bb["CSRelease"] = CSRelease
        return bb
    }

    // -- branches of trunk levels (fixtures.md#branches) --------------------

    private class QueueGateOnce(bb: Blackboard, name: String) : BlackboardQueueCVED(bb, name) {
        @Volatile var closedOnce = false
        override suspend fun priorCb(blackboard: Blackboard): Boolean {
            if (!closedOnce) { closedOnce = true; return false }
            return super.priorCb(blackboard)
        }
        override suspend fun postCb(blackboard: Blackboard) { (blackboard["fx_world"] as World).add("post_cb") }
        override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) { (blackboard["fx_world"] as World).add("after_drain", gateOpen) }
    }

    private class QueueRouted(bb: Blackboard, name: String) : BlackboardQueueCVED(bb, name) {
        override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
            super.doDispatch(blackboard, if (item.firstOrNull() == "FxAlias") listOf("FxLog") + item.drop(1) else item)
    }

    private class CSTraced(bb: Blackboard, name: String) : CSBQCVED(bb, name) {
        override suspend fun priorCb(blackboard: Blackboard): Boolean {
            (blackboard["fx_world"] as World).add("prior_cb")
            return super.priorCb(blackboard)
        }
    }

    private class SimStepped(bb: Blackboard, name: String) : SimClockCSBQCVED(bb, name) {
        override suspend fun stepWorld(fromT: Double, toT: Double) { (blackboard!!["fx_world"] as World).add("step", fromT, toT) }
    }

    private fun makeDispatch(kind: String, bb: Blackboard, java: Boolean): BlackboardQueueCVED = (if (java) io.github.pontlabsai.eventdispatch.java.JavaBranches.make(kind, bb, "fx") else null) ?: when (kind) {
        "queue" -> BlackboardQueueCVED(bb, "fx")
        "cs" -> CSBQCVED(bb, "fx")
        "sim" -> SimClockCSBQCVED(bb, "fx")
        "sim-recording" -> SimClockRecordingDispatch(bb, "fx")
        "wall-recording" -> WallClockRecordingDispatch(bb, "fx")
        "queue-gate-once" -> QueueGateOnce(bb, "fx")
        "queue-routed" -> QueueRouted(bb, "fx")
        "cs-traced" -> CSTraced(bb, "fx")
        "sim-stepped" -> SimStepped(bb, "fx")
        else -> throw IllegalArgumentException("unknown dispatch $kind")
    }.also { it.logger = Logger.Discard }

    // -- expectations ---------------------------------------------------

    private fun indexOf(trace: List<Any?>, entry: Any?): Int = canon(entry).let { want -> trace.indexOfFirst { canon(it) == want } }

    private fun checkTrace(trace: List<Any?>, exp: Map<*, *>): String? {
        exp["equals"]?.let { if (canon(trace) != canon(it)) return "trace != expected\n  got:  ${canon(trace)}\n  want: ${canon(it)}" }
        (exp["contains"] as? List<*>)?.forEach { if (indexOf(trace, it) < 0) return "trace missing ${canon(it)} (trace: ${canon(trace)})" }
        (exp["absent"] as? List<*>)?.forEach { if (indexOf(trace, it) >= 0) return "trace has ${canon(it)} (trace: ${canon(trace)})" }
        (exp["order"] as? List<*>)?.forEach { pair ->
            val p = pair as List<*>
            val a = indexOf(trace, p[0]); val b = indexOf(trace, p[1])
            if (a < 0 || b < 0 || a >= b) return "order ${canon(p[0])} < ${canon(p[1])} violated (trace: ${canon(trace)})"
        }
        (exp["length"] as? Number)?.let { if (trace.size != it.toInt()) return "trace length ${trace.size} != ${it.toInt()} (trace: ${canon(trace)})" }
        return null
    }

    private fun checkRecords(records: List<Record>, exp: Map<*, *>): String? {
        val want = exp["equals"] as? List<*> ?: emptyList<Any?>()
        if (records.size != want.size) return "${records.size} records, want ${want.size}: ${canon(records)}"
        for ((i, w) in want.withIndex()) {
            val r = records[i]
            for ((k, v) in w as Map<*, *>) {
                when (k) {
                    "\$present" -> (v as List<*>).forEach { if (it !in r) return "record $i lacks $it: ${canon(r)}" }
                    "\$absent" -> (v as List<*>).forEach { if (it in r) return "record $i has $it: ${canon(r)}" }
                    else -> if (k !in r || canon(r[k]) != canon(v)) return "record $i $k = ${canon(r[k])}, want ${canon(v)}: ${canon(r)}"
                }
            }
        }
        return null
    }

    private suspend fun settleOn(signature: () -> String, queueLength: () -> Int): String? {
        val deadline = System.nanoTime() + 5_000_000_000L
        var last = ""; var stable = 0
        while (System.nanoTime() < deadline) {
            val sig = signature()
            stable = if (sig == last) stable + 1 else 0
            last = sig
            if (stable >= 15 && queueLength() == 0) return null
            delay(10)
        }
        return "did not settle: queue, trace, records, live, scheduled = $last"
    }

    // -- dispatch scenarios ----------------------------------------------

    private inner class Harness(val sc: Map<String, Any?>, java: Boolean) {
        val bb = blackboard()
        val w = world(bb)
        val d = makeDispatch(sc["dispatch"] as String, bb, java)

        fun records(): List<Record> = (bb[RECORDINGS_KEY] as? RecordingLog)?.snapshot() ?: emptyList()
        fun signature() = "${d.queueLength} ${w.snapshot().size} ${records().size} ${d.liveEvents} ${(d as? SimClockCSBQCVED)?.scheduledEvents ?: 0}"

        suspend fun step(st: Map<*, *>): String? {
            jitter()
            when (val op = st["op"]) {
                "inject" -> d.enqueue(*items(st["items"] as List<Any?>))
                "settle" -> return settleOn(::signature) { d.queueLength }
                "release_latch" -> w.open(st["key"].toString())
                "switch" -> d.dispatchSwitch = st["on"] as Boolean
                "clear_cs_waits" -> (d as? CSBQCVED)?.clearCsWaits(bb, st["key"] as String?)
                "cancel" -> {
                    val id = (st["event_id"] as Number).toInt()
                    (d as? SimClockCSBQCVED)?.cancel(id)
                    (d as? WallClockRecordingDispatch)?.cancel(id)
                }
                "expect" -> {
                    (st["trace"] as? Map<*, *>)?.let { e -> checkTrace(w.snapshot(), e)?.let { return it } }
                    (st["records"] as? Map<*, *>)?.let { e -> checkRecords(records(), e)?.let { return it } }
                }
                else -> return "unknown op $op"
            }
            return null
        }

        suspend fun run(): String? {
            d.start()
            try {
                for (st in sc["steps"] as List<*>) step(st as Map<*, *>)?.let { return it }
                return null
            } finally {
                w.openAll()
                (d as? CSBQCVED)?.clearCsWaits(bb)
                (d as? WallClockRecordingDispatch)?.let { wall -> wall.runningRecordings.forEach { wall.cancel(it) } }
                d.stop()
                val stopped = withTimeoutOrNull(2000) { d.join() } != null
                d.close()
                if (!stopped) return "dispatch did not stop"
            }
        }
    }

    /** `core`: an EventDispatch with no queue; dispatch_direct calls its dispatch (trunk.md#eventdispatch). */
    private inner class CoreHarness(val sc: Map<String, Any?>) {
        val bb = blackboard()
        val w = world(bb)
        val d = EventDispatch(bb, "fx_dispatch").also { it.logger = Logger.Discard }

        suspend fun run(): String? {
            try {
                for (raw in sc["steps"] as List<*>) {
                    val st = raw as Map<*, *>
                    jitter()
                    when (val op = st["op"]) {
                        "dispatch_direct" -> {
                            val it = st["item"] as List<Any?>
                            val type = bb[it[0] as String] as EventType<*>
                            val ds = type.deserialize(d, bb, it.drop(1))
                            try {
                                d.dispatch(type.new(ds.eventId, ds.blackboard), ds.args)
                            } catch (e: IllegalStateException) { // refused: the switch is off
                            }
                        }
                        "settle" -> settleOn({ "0 ${w.snapshot().size} 0 ${d.liveEvents} 0" }, { 0 })?.let { return it }
                        "switch" -> d.dispatchSwitch = st["on"] as Boolean
                        "expect" -> (st["trace"] as? Map<*, *>)?.let { e -> checkTrace(w.snapshot(), e)?.let { return it } }
                        else -> return "unknown op $op for core"
                    }
                }
                return null
            } finally {
                w.openAll()
                d.close()
            }
        }
    }

    // -- composite semaphore unit scenarios -------------------------------

    private class UnitHarness(val sc: Map<String, Any?>) {
        val cs = CompositeSemaphore((sc["keys"] as List<*>).map { it as String })
        val waiters = HashMap<String, kotlinx.coroutines.Deferred<Any?>>()
        // waiters outlive the step that starts them
        val scope = kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.SupervisorJob() + kotlinx.coroutines.Dispatchers.Default)

        suspend fun op(st: Map<*, *>): String? {
            when (val op = st["op"]) {
                "acquire" -> {
                    val id = st["id"] as String
                    val registered = CompletableDeferred<Unit>()
                    val waiter = scope.async { cs.acquire(id) { registered.complete(Unit) } }
                    withTimeoutOrNull(5000) {
                        kotlinx.coroutines.selects.select<Unit> {
                            registered.onAwait { }
                            waiter.onJoin { }
                        }
                    }
                    val failed = waiter.isCompleted && waiter.getCompletionExceptionOrNull() != null
                    when {
                        st["expect_error"] == true -> if (!failed) return "acquire $id should fail"
                        failed -> return "acquire $id failed: ${waiter.getCompletionExceptionOrNull()}"
                        !registered.isCompleted -> return "acquire $id did not register"
                        else -> waiters[id] = waiter
                    }
                }
                "release" -> cs.release(st["key"] as String, st["status"])
                "add_left" -> cs.addLeft(st["key"] as String)
                "clear_left" -> cs.clearLeft(st["key"] as String)
                "forget" -> waiters.remove(st["id"] as String) // rights are forgotten when released
                "repeat" -> repeat((st["n"] as Number).toInt()) {
                    for (s in st["steps"] as List<*>) op(s as Map<*, *>)?.let { return it }
                }
                "expect" -> {
                    (st["released"] as? List<*>)?.forEach { id ->
                        val w = waiters.getValue(id as String)
                        val status = withTimeoutOrNull(200) { w.await() }
                        if (!w.isCompleted) return "$id not released"
                        if ("status" in st && canon(status) != canon(st["status"])) return "$id status ${canon(status)}, want ${canon(st["status"])}"
                    }
                    (st["waiting"] as? List<*>)?.forEach { id ->
                        val w = waiters.getValue(id as String)
                        withTimeoutOrNull(50) { w.join() }
                        if (w.isCompleted) return "$id released early"
                    }
                }
                else -> return "unknown op $op"
            }
            return null
        }

        suspend fun run(): String? {
            try {
                for (st in sc["steps"] as List<*>) op(st as Map<*, *>)?.let { return it }
                return null
            } finally {
                cs.releaseAll(null) // unblock anything left waiting
                scope.coroutineContext[kotlinx.coroutines.Job]?.cancel()
            }
        }
    }
}
