package io.github.pontlabsai.eventdispatch

/**
 * A short, non-suspending critical section. Never suspend inside
 * [locked]: waiting is done with suspension (deferreds, channels)
 * outside it.
 */
internal expect class SyncLock() {
    fun <T> locked(block: () -> T): T
}

/** A counter safe for concurrent use. */
internal expect class AtomicCount() {
    fun get(): Long
    fun add(delta: Long): Long
}
