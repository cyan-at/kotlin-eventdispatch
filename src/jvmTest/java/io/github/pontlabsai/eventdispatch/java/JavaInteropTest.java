package io.github.pontlabsai.eventdispatch.java;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import io.github.pontlabsai.eventdispatch.Blackboard;
import io.github.pontlabsai.eventdispatch.BlackboardQueueCVED;
import io.github.pontlabsai.eventdispatch.BlockingEvent;
import io.github.pontlabsai.eventdispatch.BlockingRecordingEvent;
import io.github.pontlabsai.eventdispatch.BlockingSimEvent;
import io.github.pontlabsai.eventdispatch.CSBQCVED;
import io.github.pontlabsai.eventdispatch.CoreKt;
import io.github.pontlabsai.eventdispatch.EventDispatch;
import io.github.pontlabsai.eventdispatch.EventDispatches;
import io.github.pontlabsai.eventdispatch.EventType;
import io.github.pontlabsai.eventdispatch.RecordingEventType;
import io.github.pontlabsai.eventdispatch.SimClockCSBQCVED;
import io.github.pontlabsai.eventdispatch.SimClockRecordingDispatch;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

/** The library as Java code sees it: plain classes, blocking events. */
public class JavaInteropTest {
    static final List<String> OUT = Collections.synchronizedList(new ArrayList<>());
    static CountDownLatch done;

    /** Greet prints, then hands off to the next event. */
    public static final class Greet extends BlockingEvent {
        public static final EventType<Greet> TYPE = new EventType<>(Greet::new);

        public Greet(int id, Blackboard bb) { super(id, bb); }

        @Override public Object dispatchBlocking(EventDispatch ed, List<?> args) {
            OUT.add("hello, " + args.get(0));
            return null;
        }

        @Override public void finishBlocking(EventDispatch ed, List<?> args) {
            ((BlackboardQueueCVED) ed).enqueue(CoreKt.item("Bye", args.get(0)));
        }
    }

    public static final class Bye extends BlockingEvent {
        public static final EventType<Bye> TYPE = new EventType<>(Bye::new);

        public Bye(int id, Blackboard bb) { super(id, bb); }

        @Override public Object dispatchBlocking(EventDispatch ed, List<?> args) { return null; }

        @Override public void finishBlocking(EventDispatch ed, List<?> args) {
            OUT.add("bye, " + args.get(0));
            done.countDown();
        }
    }

    @Test
    public void readmeExampleInJava() throws Exception {
        OUT.clear();
        done = new CountDownLatch(1);
        Blackboard blackboard = new Blackboard(); // the blackboard is the registry
        blackboard.set("Greet", Greet.TYPE);
        blackboard.set("Bye", Bye.TYPE);

        CSBQCVED d = new CSBQCVED(blackboard, "main");
        d.start();
        // waits for a round of "a" and "b", then runs Greet
        d.enqueue(CoreKt.item("CSWait", "a,b", "main", "Greet", "world"));
        d.enqueue(CoreKt.item("CSRelease", "a,b", 0, 0));
        assertTrue(done.await(5, TimeUnit.SECONDS));
        d.stop();
        assertTrue(EventDispatches.join(d, 5, TimeUnit.SECONDS));
        assertEquals(List.of("hello, world", "bye, world"), new ArrayList<>(OUT));
    }

    public static final class Step extends BlockingSimEvent {
        public Step(int id, Blackboard bb) { super(id, bb); }

        @Override public double dispatchBlocking(EventDispatch ed, List<?> args) {
            return ((Number) args.get(1)).doubleValue();
        }

        @Override public void finishBlocking(EventDispatch ed, List<?> args) {
            OUT.add(args.get(0) + "@" + ((SimClockCSBQCVED) ed).getNow());
            if (OUT.size() == 2) done.countDown();
        }
    }

    @Test
    public void simInJava() throws Exception {
        OUT.clear();
        done = new CountDownLatch(1);
        Blackboard bb = new Blackboard();
        bb.set("S", new EventType<>(Step::new));
        SimClockCSBQCVED d = new SimClockCSBQCVED(bb, "s");
        d.start();
        d.enqueue(CoreKt.item("S", "a", 3), CoreKt.item("S", "b", 1));
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertEquals(List.of("b@1.0", "a@3.0"), new ArrayList<>(OUT));
        d.stop();
        EventDispatches.join(d, 5, TimeUnit.SECONDS);
    }

    public static final class Move extends BlockingRecordingEvent {
        public Move(int id, Blackboard bb) { super(id, bb); }

        @Override public Object dispatchBlocking(EventDispatch ed, List<?> args) { return 2.0; }

        @Override public Object runOutcomeBlocking(EventDispatch ed, List<?> args) { return "ARRIVED"; }
    }

    @Test
    public void recordingInJava() {
        Blackboard bb = new Blackboard();
        bb.set("Move", new RecordingEventType<>(Move::new));
        SimClockRecordingDispatch d = new SimClockRecordingDispatch(bb, "s");
        d.start();
        d.enqueue(CoreKt.item("Move"));
        List<Map<String, Object>> records = EventDispatches.take(d.getRecordings(), 5, TimeUnit.SECONDS);
        assertEquals(1, records.size());
        assertEquals("ARRIVED", records.get(0).get("outcome"));
        assertEquals("Move", records.get(0).get("event"));
        d.stop();
        EventDispatches.join(d, 5, TimeUnit.SECONDS);
    }
}
