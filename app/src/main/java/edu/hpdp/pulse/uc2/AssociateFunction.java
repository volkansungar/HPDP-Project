package edu.hpdp.pulse.uc2;

import edu.hpdp.pulse.io.*;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Event-time shell around Associator. A trigger at t is certain to have arrived at t + 2 s chunk + L. */
public class AssociateFunction extends KeyedProcessFunction<Integer, TriggerRow, CandidateRow> {
    static final long WINDOW = 15_000;
    private final long settleMs;
    private transient Map<String, double[]> stations;
    private transient ValueState<Associator> state;

    public AssociateFunction(long latenessMs) { this.settleMs = 2000 + latenessMs; }

    @Override public void open(OpenContext c) throws Exception {
        stations = Assets.stationCoordinates();
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("associator", Associator.class));
    }

    @Override public void processElement(TriggerRow t, Context ctx, Collector<CandidateRow> out) throws Exception {
        Associator a = state.value();
        if (a == null) a = new Associator(WINDOW, 150);
        a.add(t.eventMs, t.seedId);
        ctx.timerService().registerEventTimeTimer(t.eventMs + settleMs);
        ctx.timerService().registerEventTimeTimer(t.eventMs + WINDOW + settleMs);
        state.update(a);
    }

    @Override public void onTimer(long ts, OnTimerContext ctx, Collector<CandidateRow> out) throws Exception {
        Associator a = state.value();
        a.advance(ts - settleMs, stations).forEach(out::collect);
        state.update(a);
    }
}
