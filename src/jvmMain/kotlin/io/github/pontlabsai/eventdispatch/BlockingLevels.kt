@file:JvmName("BlockingLevels")

package io.github.pontlabsai.eventdispatch

import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible

// Java branches. A level's hooks are Kotlin suspend functions, which
// Java cannot override; each class here is a level whose hooks call
// plain, blocking twins that Java overrides. In a twin,
// super.xBlocking(...) runs the level's own hook (the reference's
// super().x(...)). Each twin runs on Dispatchers.IO, so it may block.
//
//   class Gated extends BlockingCSBQCVED {
//       Gated(Blackboard bb) { super(bb, "main"); }
//       @Override public boolean priorCbBlocking(Blackboard bb) {
//           return ready() && super.priorCbBlocking(bb);  // then the CS gate
//       }
//   }

/** BlackboardQueueCVED for Java branches: the queue level, with blocking hooks to override. */
open class BlockingBlackboardQueueCVED @JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : BlackboardQueueCVED(blackboard, name, context) {
    final override suspend fun idle(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { idleBlocking(blackboard) }
    final override suspend fun priorCb(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { priorCbBlocking(blackboard) }
    final override suspend fun drain(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { drainBlocking(blackboard) }
    final override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
        runInterruptible(Dispatchers.IO) { doDispatchBlocking(blackboard, item) }
    final override suspend fun postCb(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { postCbBlocking(blackboard) }
    final override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) =
        runInterruptible(Dispatchers.IO) { afterDrainBlocking(blackboard, gateOpen) }

    /** [BlackboardQueueCVED.idle]. */
    open fun idleBlocking(blackboard: Blackboard): Boolean = runBlocking { super.idle(blackboard) }

    /** [BlackboardQueueCVED.priorCb]: false closes the gate this cycle. */
    open fun priorCbBlocking(blackboard: Blackboard): Boolean = runBlocking { super.priorCb(blackboard) }

    /** [BlackboardQueueCVED.drain]: calls [doDispatch] (so [doDispatchBlocking]) per item. */
    open fun drainBlocking(blackboard: Blackboard) = runBlocking { super.drain(blackboard) }

    /** [BlackboardQueueCVED.doDispatch]. */
    open fun doDispatchBlocking(blackboard: Blackboard, item: Item): Boolean = runBlocking { super.doDispatch(blackboard, item) }

    /** [BlackboardQueueCVED.postCb]. */
    open fun postCbBlocking(blackboard: Blackboard) = runBlocking { super.postCb(blackboard) }

    /** [BlackboardQueueCVED.afterDrain]. */
    open fun afterDrainBlocking(blackboard: Blackboard, gateOpen: Boolean) = runBlocking { super.afterDrain(blackboard, gateOpen) }
}

/** CSBQCVED for Java branches: the CS level (its priorCb is the CS gate), with blocking hooks to override. */
open class BlockingCSBQCVED @JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : CSBQCVED(blackboard, name, context) {
    final override suspend fun idle(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { idleBlocking(blackboard) }
    final override suspend fun priorCb(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { priorCbBlocking(blackboard) }
    final override suspend fun drain(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { drainBlocking(blackboard) }
    final override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
        runInterruptible(Dispatchers.IO) { doDispatchBlocking(blackboard, item) }
    final override suspend fun postCb(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { postCbBlocking(blackboard) }
    final override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) =
        runInterruptible(Dispatchers.IO) { afterDrainBlocking(blackboard, gateOpen) }

    /** [CSBQCVED.idle]. */
    open fun idleBlocking(blackboard: Blackboard): Boolean = runBlocking { super.idle(blackboard) }

    /** [CSBQCVED.priorCb]: false closes the gate this cycle. */
    open fun priorCbBlocking(blackboard: Blackboard): Boolean = runBlocking { super.priorCb(blackboard) }

    /** [CSBQCVED.drain]: calls [doDispatch] (so [doDispatchBlocking]) per item. */
    open fun drainBlocking(blackboard: Blackboard) = runBlocking { super.drain(blackboard) }

    /** [CSBQCVED.doDispatch]. */
    open fun doDispatchBlocking(blackboard: Blackboard, item: Item): Boolean = runBlocking { super.doDispatch(blackboard, item) }

    /** [CSBQCVED.postCb]. */
    open fun postCbBlocking(blackboard: Blackboard) = runBlocking { super.postCb(blackboard) }

    /** [CSBQCVED.afterDrain]. */
    open fun afterDrainBlocking(blackboard: Blackboard, gateOpen: Boolean) = runBlocking { super.afterDrain(blackboard, gateOpen) }
}

/** SimClockCSBQCVED for Java branches: the sim level, with blocking hooks to override. */
open class BlockingSimClockCSBQCVED @JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : SimClockCSBQCVED(blackboard, name, context) {
    final override suspend fun idle(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { idleBlocking(blackboard) }
    final override suspend fun priorCb(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { priorCbBlocking(blackboard) }
    final override suspend fun drain(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { drainBlocking(blackboard) }
    final override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
        runInterruptible(Dispatchers.IO) { doDispatchBlocking(blackboard, item) }
    final override suspend fun postCb(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { postCbBlocking(blackboard) }
    final override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) =
        runInterruptible(Dispatchers.IO) { afterDrainBlocking(blackboard, gateOpen) }

    /** [SimClockCSBQCVED.idle]. */
    open fun idleBlocking(blackboard: Blackboard): Boolean = runBlocking { super.idle(blackboard) }

    /** [SimClockCSBQCVED.priorCb]: false closes the gate this cycle. */
    open fun priorCbBlocking(blackboard: Blackboard): Boolean = runBlocking { super.priorCb(blackboard) }

    /** [SimClockCSBQCVED.drain]: calls [doDispatch] (so [doDispatchBlocking]) per item. */
    open fun drainBlocking(blackboard: Blackboard) = runBlocking { super.drain(blackboard) }

    /** [SimClockCSBQCVED.doDispatch]. */
    open fun doDispatchBlocking(blackboard: Blackboard, item: Item): Boolean = runBlocking { super.doDispatch(blackboard, item) }

    /** [SimClockCSBQCVED.postCb]. */
    open fun postCbBlocking(blackboard: Blackboard) = runBlocking { super.postCb(blackboard) }

    /** [SimClockCSBQCVED.afterDrain]. */
    open fun afterDrainBlocking(blackboard: Blackboard, gateOpen: Boolean) = runBlocking { super.afterDrain(blackboard, gateOpen) }

    final override suspend fun stepWorld(fromT: Double, toT: Double) = runInterruptible(Dispatchers.IO) { stepWorldBlocking(fromT, toT) }

    /** [SimClockCSBQCVED.stepWorld]; override [engineAttached] too when it steps an engine. */
    open fun stepWorldBlocking(fromT: Double, toT: Double) = runBlocking { super.stepWorld(fromT, toT) }
}

/** SimClockRecordingDispatch for Java branches: recording on the sim clock, with blocking hooks to override. */
open class BlockingSimClockRecordingDispatch @JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : SimClockRecordingDispatch(blackboard, name, context) {
    final override suspend fun idle(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { idleBlocking(blackboard) }
    final override suspend fun priorCb(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { priorCbBlocking(blackboard) }
    final override suspend fun drain(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { drainBlocking(blackboard) }
    final override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
        runInterruptible(Dispatchers.IO) { doDispatchBlocking(blackboard, item) }
    final override suspend fun postCb(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { postCbBlocking(blackboard) }
    final override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) =
        runInterruptible(Dispatchers.IO) { afterDrainBlocking(blackboard, gateOpen) }

    /** [SimClockRecordingDispatch.idle]. */
    open fun idleBlocking(blackboard: Blackboard): Boolean = runBlocking { super.idle(blackboard) }

    /** [SimClockRecordingDispatch.priorCb]: false closes the gate this cycle. */
    open fun priorCbBlocking(blackboard: Blackboard): Boolean = runBlocking { super.priorCb(blackboard) }

    /** [SimClockRecordingDispatch.drain]: calls [doDispatch] (so [doDispatchBlocking]) per item. */
    open fun drainBlocking(blackboard: Blackboard) = runBlocking { super.drain(blackboard) }

    /** [SimClockRecordingDispatch.doDispatch]. */
    open fun doDispatchBlocking(blackboard: Blackboard, item: Item): Boolean = runBlocking { super.doDispatch(blackboard, item) }

    /** [SimClockRecordingDispatch.postCb]. */
    open fun postCbBlocking(blackboard: Blackboard) = runBlocking { super.postCb(blackboard) }

    /** [SimClockRecordingDispatch.afterDrain]. */
    open fun afterDrainBlocking(blackboard: Blackboard, gateOpen: Boolean) = runBlocking { super.afterDrain(blackboard, gateOpen) }

    final override suspend fun stepWorld(fromT: Double, toT: Double) = runInterruptible(Dispatchers.IO) { stepWorldBlocking(fromT, toT) }

    /** [SimClockRecordingDispatch.stepWorld]; override [engineAttached] too when it steps an engine. */
    open fun stepWorldBlocking(fromT: Double, toT: Double) = runBlocking { super.stepWorld(fromT, toT) }
}

/** WallClockRecordingDispatch for Java branches: recording on the wall clock, with blocking hooks to override. */
open class BlockingWallClockRecordingDispatch @JvmOverloads constructor(
    blackboard: Blackboard,
    name: String,
    context: CoroutineContext = Dispatchers.Default,
) : WallClockRecordingDispatch(blackboard, name, context) {
    final override suspend fun idle(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { idleBlocking(blackboard) }
    final override suspend fun priorCb(blackboard: Blackboard): Boolean = runInterruptible(Dispatchers.IO) { priorCbBlocking(blackboard) }
    final override suspend fun drain(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { drainBlocking(blackboard) }
    final override suspend fun doDispatch(blackboard: Blackboard, item: Item): Boolean =
        runInterruptible(Dispatchers.IO) { doDispatchBlocking(blackboard, item) }
    final override suspend fun postCb(blackboard: Blackboard) = runInterruptible(Dispatchers.IO) { postCbBlocking(blackboard) }
    final override suspend fun afterDrain(blackboard: Blackboard, gateOpen: Boolean) =
        runInterruptible(Dispatchers.IO) { afterDrainBlocking(blackboard, gateOpen) }

    /** [WallClockRecordingDispatch.idle]. */
    open fun idleBlocking(blackboard: Blackboard): Boolean = runBlocking { super.idle(blackboard) }

    /** [WallClockRecordingDispatch.priorCb]: false closes the gate this cycle. */
    open fun priorCbBlocking(blackboard: Blackboard): Boolean = runBlocking { super.priorCb(blackboard) }

    /** [WallClockRecordingDispatch.drain]: calls [doDispatch] (so [doDispatchBlocking]) per item. */
    open fun drainBlocking(blackboard: Blackboard) = runBlocking { super.drain(blackboard) }

    /** [WallClockRecordingDispatch.doDispatch]. */
    open fun doDispatchBlocking(blackboard: Blackboard, item: Item): Boolean = runBlocking { super.doDispatch(blackboard, item) }

    /** [WallClockRecordingDispatch.postCb]. */
    open fun postCbBlocking(blackboard: Blackboard) = runBlocking { super.postCb(blackboard) }

    /** [WallClockRecordingDispatch.afterDrain]. */
    open fun afterDrainBlocking(blackboard: Blackboard, gateOpen: Boolean) = runBlocking { super.afterDrain(blackboard, gateOpen) }
}
