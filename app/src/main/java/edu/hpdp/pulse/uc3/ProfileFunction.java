package edu.hpdp.pulse.uc3;

import java.io.Serializable;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Keyed by cell: applies changes in event-time order, emits a profile per slot and its label 14 days later. */
public class ProfileFunction extends KeyedProcessFunction<String, CellMsg, Profile> {
    public static final OutputTag<LabelRow> LABELS = new OutputTag<>("labels") {};
    static final long LABEL_DELAY = 14 * CellHistory.DAY;

    public static class State implements Serializable {
        CellHistory history;
        TreeMap<Long, ArrayList<CellMsg>> pending = new TreeMap<>();
        TreeSet<Long> unlabelled = new TreeSet<>();
        long lastMs = Long.MIN_VALUE;
    }

    private final boolean seedLastM3;
    private transient Map<String, Cells.Cell> cells;
    private transient ValueState<State> state;

    /** seedLastM3: the topic starts on 2019-06-04, so take older M >= 3 times from cells_v1.json. */
    public ProfileFunction(boolean seedLastM3) { this.seedLastM3 = seedLastM3; }

    @Override public void open(OpenContext c) throws Exception {
        cells = Cells.load();
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("cell", State.class));
    }

    @Override public void processElement(CellMsg m, Context ctx, Collector<Profile> out) throws Exception {
        State s = state.value();
        if (s == null) {
            s = new State();
            s.history = new CellHistory(seedLastM3 ? cells.get(m.cell).lastM3Ms() : null);
        }
        s.pending.computeIfAbsent(m.timeMs, k -> new ArrayList<>()).add(m);
        ctx.timerService().registerEventTimeTimer(m.timeMs);
        state.update(s);
    }

    @Override public void onTimer(long ts, OnTimerContext ctx, Collector<Profile> out) throws Exception {
        State s = state.value();
        String cell = ctx.getCurrentKey();
        while (!s.pending.isEmpty() && s.pending.firstKey() <= ts) {
            var e = s.pending.pollFirstEntry();
            s.lastMs = e.getKey();
            List<CellMsg> l = e.getValue();
            l.sort(Comparator.comparing((CellMsg m) -> m.kind == CellMsg.TICK).thenComparing(m -> m.eventId == null ? "" : m.eventId)
                .thenComparingInt(m -> m.version).thenComparingInt(m -> m.kind));
            // same event, same instant: the old version must go before the new one is added
            for (CellMsg m : l) {
                switch (m.kind) {
                    case CellMsg.REMOVE -> s.history.remove(m.eventId, m.originMs);
                    case CellMsg.ADD -> s.history.add(m.eventId, m.originMs, m.magnitude);
                    default -> {
                        out.collect(s.history.profile(cell, m.timeMs, cells.get(cell)));
                        s.unlabelled.add(m.timeMs);
                        ctx.timerService().registerEventTimeTimer(m.timeMs + LABEL_DELAY);
                    }
                }
            }
        }
        // At the end of a bounded run all timers fire; labels beyond the data stay PENDING_LABEL.
        long known = ctx.timerService().currentWatermark() == Long.MAX_VALUE ? s.lastMs : ts;
        while (!s.unlabelled.isEmpty() && s.unlabelled.first() + LABEL_DELAY <= Math.min(ts, known)) {
            LabelRow r = new LabelRow();
            r.cell = cell; r.slotMs = s.unlabelled.pollFirst(); r.cutoffMs = r.slotMs + LABEL_DELAY;
            r.label = s.history.label(r.slotMs);
            ctx.output(LABELS, r);
        }
        state.update(s);
    }
}
