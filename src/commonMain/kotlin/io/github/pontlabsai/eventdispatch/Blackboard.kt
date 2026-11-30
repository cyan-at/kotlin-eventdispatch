package io.github.pontlabsai.eventdispatch

/**
 * The key/value store events and dispatchers share. Safe for
 * concurrent use; values may be of any type.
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

    /**
     * Replaces [key]'s value with [fn] of the old one (null if unset),
     * atomically. [fn] must not call back into the blackboard.
     */
    fun update(key: String, fn: (Any?) -> Any?): Any? = lock.locked {
        fn(map[key]).also { map[key] = it }
    }
}
