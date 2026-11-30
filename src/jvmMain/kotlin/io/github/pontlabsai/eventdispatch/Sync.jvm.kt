package io.github.pontlabsai.eventdispatch

import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

internal actual class SyncLock actual constructor() {
    private val lock = ReentrantLock()
    actual fun <T> locked(block: () -> T): T = lock.withLock(block)
}

internal actual class AtomicCount actual constructor() {
    private val value = AtomicLong()
    actual fun get(): Long = value.get()
    actual fun add(delta: Long): Long = value.addAndGet(delta)
}
