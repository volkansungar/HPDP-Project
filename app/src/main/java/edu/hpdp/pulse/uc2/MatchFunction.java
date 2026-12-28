package edu.hpdp.pulse.uc2;

import edu.hpdp.pulse.io.*;
import java.io.Serializable;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/** Feeds Matcher in event-time order: both inputs wait until the joint watermark passes their time. */
public class MatchFunction extends KeyedCoProcessFunction<Integer, CandidateRow, CatalogMsg, CandidateRow> {
    public static class State implements Serializable {
        Matcher matcher = new Matcher();
        TreeMap<Long, ArrayList<CandidateRow>> cands = new TreeMap<>();
        TreeMap<Long, ArrayList<CatalogMsg>> pubs = new TreeMap<>();
        TreeSet<Long> expiries = new TreeSet<>();
    }

    private transient Map<String, double[]> stations;
    private transient ValueState<State> state;

    @Override public void open(OpenContext c) throws Exception {
        stations = Assets.stationCoordinates();
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("matcher", State.class));
    }

    @Override public void processElement1(CandidateRow r, Context ctx, Collector<CandidateRow> out) throws Exception {
        State s = get();
        s.cands.computeIfAbsent(r.stateEventMs, k -> new ArrayList<>()).add(r);
        ctx.timerService().registerEventTimeTimer(r.stateEventMs);
        state.update(s);
    }

    @Override public void processElement2(CatalogMsg m, Context ctx, Collector<CandidateRow> out) throws Exception {
        State s = get();
        s.pubs.computeIfAbsent(m.timeMs, k -> new ArrayList<>()).add(m);
        ctx.timerService().registerEventTimeTimer(m.timeMs);
        state.update(s);
    }

    @Override public void onTimer(long ts, OnTimerContext ctx, Collector<CandidateRow> out) throws Exception {
        State s = get();
        while (!s.cands.isEmpty() && s.cands.firstKey() <= ts) {
            List<CandidateRow> l = s.cands.pollFirstEntry().getValue();
            l.sort(Comparator.comparing(r -> r.candidateId));
            for (CandidateRow r : l) {
                double[] p = stations.get(r.stations.get(0));
                s.matcher.addCandidate(r, p[0], p[1], ts).forEach(out::collect);
                s.expiries.add(r.firstTriggerMs);
                ctx.timerService().registerEventTimeTimer(r.firstTriggerMs + Matcher.DAY);
            }
        }
        while (!s.pubs.isEmpty() && s.pubs.firstKey() <= ts) {
            List<CatalogMsg> l = s.pubs.pollFirstEntry().getValue();
            l.sort(Comparator.comparing((CatalogMsg m) -> m.eventId).thenComparingInt(m -> m.version));
            for (CatalogMsg m : l) s.matcher.publish(m, ts).forEach(out::collect);
        }
        while (!s.expiries.isEmpty() && s.expiries.first() + Matcher.DAY <= ts)
            s.matcher.expire(s.expiries.pollFirst(), ts).forEach(out::collect);
        s.matcher.prune(ts);
        state.update(s);
    }

    private State get() throws Exception {
        State s = state.value();
        return s == null ? new State() : s;
    }
}
