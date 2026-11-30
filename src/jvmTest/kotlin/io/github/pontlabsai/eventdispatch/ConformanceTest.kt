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
 * conformance/README.md). Implemented profiles: base (queue, cs).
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
        private val implemented = setOf("queue", "cs")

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
                if (scenario["unit"] == "composite_semaphore") UnitHarness(scenario).run() else Harness(scenario).run()
            }
            if (err != null) throw AssertionError("$id rep $rep (seed $seed): $err")
        }
    }

    // -- fixtures (spec conformance/fixtures.md) ----------------------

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

    private class Fx(
        val w: World,
        val onDispatch: suspend (World, Env, List<Any?>) -> Unit,
        val onFinish: suspend (World, Env, List<Any?>) -> Unit,
    ) : Event {
        override suspend fun dispatch(env: Env, args: List<Any?>) {
            jitter()
            onDispatch(w, env, args)
        }

        override suspend fun finish(env: Env, args: List<Any?>) {
            jitter()
            onFinish(w, env, args)
        }
    }

    private fun items(v: List<Any?>): Array<Item> =
        v.filterIsInstance<List<Any?>>().toTypedArray()

    private fun registerFixtures(d: Dispatcher, w: World) {
        fun reg(name: String, onDispatch: suspend (World, Env, List<Any?>) -> Unit, onFinish: suspend (World, Env, List<Any?>) -> Unit) =
            d.register(name) { Fx(w, onDispatch, onFinish) }
        val traceDispatch: suspend (World, Env, List<Any?>) -> Unit = { w, _, a -> w.add("dispatch", a[0]) }
        val traceFinish: suspend (World, Env, List<Any?>) -> Unit = { w, _, a -> w.add("finish", a[0]) }
        val nothing: suspend (World, Env, List<Any?>) -> Unit = { _, _, _ -> }
        reg("FxLog", traceDispatch, traceFinish)
        reg("FxThen", traceDispatch) { w, env, a -> w.add("finish", a[0]); env.enqueue(*items(a.drop(1))) }
        reg("FxId", nothing) { w, env, a -> w.add("id", a[0], env.id) }
        reg("FxFail", { w, _, a -> w.add("dispatch", a[0]); throw RuntimeException("FxFail: dispatch error (expected)") }, traceFinish)
        reg("FxLatch", { w, _, a -> w.add("dispatch", a[0]); w.latch(a[1].toString()).await() }, traceFinish)
        reg("FxSwitchOff", { w, env, a -> w.add("dispatch", a[0]); env.dispatcher.switch = false }, traceFinish)
        reg("FxFinishFail", traceDispatch) { w, env, a ->
            env.enqueue(*items(a.drop(1)))
            w.add("finish", a[0])
            throw RuntimeException("FxFinishFail: finish error (expected)")
        }
    }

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

    // -- dispatch scenarios ----------------------------------------------

    private inner class Harness(val sc: Map<String, Any?>) {
        val w = World()
        val d = Dispatcher("fx", withCS = sc["dispatch"] == "cs", logger = Logger.Discard).also { registerFixtures(it, w) }

        fun signature() = "${d.queueLength} ${w.snapshot().size} ${d.liveEvents}"

        suspend fun settle(): String? {
            val deadline = System.nanoTime() + 5_000_000_000L
            var last = ""; var stable = 0
            while (System.nanoTime() < deadline) {
                val sig = signature()
                stable = if (sig == last) stable + 1 else 0
                last = sig
                if (stable >= 15 && d.queueLength == 0) return null
                delay(10)
            }
            return "did not settle: queue, trace, live = $last"
        }

        suspend fun step(st: Map<*, *>): String? {
            jitter()
            when (val op = st["op"]) {
                "inject" -> d.enqueue(*items(st["items"] as List<Any?>))
                "settle" -> return settle()
                "release_latch" -> w.open(st["key"].toString())
                "switch" -> d.switch = st["on"] as Boolean
                "clear_cs_waits" -> d.clearCSWaits(st["key"] as String?)
                "expect" -> (st["trace"] as? Map<*, *>)?.let { return checkTrace(w.snapshot(), it) }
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
                d.clearCSWaits()
                d.stop()
                val stopped = withTimeoutOrNull(2000) { d.join() } != null
                d.close()
                if (!stopped) return "dispatcher did not stop"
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
