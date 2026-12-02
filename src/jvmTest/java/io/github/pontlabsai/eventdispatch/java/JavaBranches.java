package io.github.pontlabsai.eventdispatch.java;

import io.github.pontlabsai.eventdispatch.Blackboard;
import io.github.pontlabsai.eventdispatch.BlackboardQueueCVED;
import io.github.pontlabsai.eventdispatch.BlockingBlackboardQueueCVED;
import io.github.pontlabsai.eventdispatch.BlockingCSBQCVED;
import io.github.pontlabsai.eventdispatch.BlockingSimClockCSBQCVED;
import java.util.ArrayList;
import java.util.List;

/**
 * The spec's branch fixtures (conformance/fixtures.md#branches), written
 * in Java on the Blocking* levels. The conformance runner drives them
 * through the same scenarios as the Kotlin branches.
 */
public final class JavaBranches {
    private JavaBranches() {}

    /** The fixtures' world: its add(Object...) appends a trace entry. */
    private static void trace(Blackboard bb, Object... entry) {
        try {
            Object w = bb.get("fx_world");
            w.getClass().getMethod("add", Object[].class).invoke(w, (Object) entry);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    public static BlackboardQueueCVED make(String kind, Blackboard bb, String name) {
        switch (kind) {
            case "queue-gate-once": return new QueueGateOnce(bb, name);
            case "queue-routed": return new QueueRouted(bb, name);
            case "cs-traced": return new CSTraced(bb, name);
            case "sim-stepped": return new SimStepped(bb, name);
            default: return null;
        }
    }

    static final class QueueGateOnce extends BlockingBlackboardQueueCVED {
        private volatile boolean closedOnce = false;

        QueueGateOnce(Blackboard bb, String name) { super(bb, name); }

        @Override public boolean priorCbBlocking(Blackboard bb) {
            if (!closedOnce) {
                closedOnce = true;
                return false;
            }
            return super.priorCbBlocking(bb);
        }

        @Override public void postCbBlocking(Blackboard bb) { trace(bb, "post_cb"); }

        @Override public void afterDrainBlocking(Blackboard bb, boolean gateOpen) { trace(bb, "after_drain", gateOpen); }
    }

    static final class QueueRouted extends BlockingBlackboardQueueCVED {
        QueueRouted(Blackboard bb, String name) { super(bb, name); }

        @Override public boolean doDispatchBlocking(Blackboard bb, List<?> item) {
            if (!item.isEmpty() && "FxAlias".equals(item.get(0))) {
                List<Object> routed = new ArrayList<>(item);
                routed.set(0, "FxLog");
                return super.doDispatchBlocking(bb, routed);
            }
            return super.doDispatchBlocking(bb, item);
        }
    }

    static final class CSTraced extends BlockingCSBQCVED {
        CSTraced(Blackboard bb, String name) { super(bb, name); }

        @Override public boolean priorCbBlocking(Blackboard bb) {
            trace(bb, "prior_cb");
            return super.priorCbBlocking(bb); // the CS gate
        }
    }

    static final class SimStepped extends BlockingSimClockCSBQCVED {
        SimStepped(Blackboard bb, String name) { super(bb, name); }

        @Override public void stepWorldBlocking(double fromT, double toT) { trace(getBlackboard(), "step", fromT, toT); }
    }
}
