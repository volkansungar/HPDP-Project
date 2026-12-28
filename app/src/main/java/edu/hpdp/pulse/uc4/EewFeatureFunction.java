package edu.hpdp.pulse.uc4;

import edu.hpdp.pulse.io.*;
import edu.hpdp.seismo.Dsp;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Joins a PRELIMINARY candidate with the 3 s windows of its first three triggers and emits as soon as the last
 * piece is there. Values do not depend on arrival order; event time is only used to forget old pieces.
 */
public class EewFeatureFunction extends KeyedCoProcessFunction<Integer, CandidateRow, PWindow, EewRow> {
    static final long WINDOW = 3000, KEEP = 120_000;
    private transient Map<String, double[]> stations;
    private transient MapState<String, PWindow> windows;
    private transient MapState<String, CandidateRow> waiting;      // candidate id -> candidate
    private transient MapState<Long, List<String>> cleanup;

    @Override public void open(OpenContext c) throws Exception {
        stations = Assets.stationCoordinates();
        windows = getRuntimeContext().getMapState(new MapStateDescriptor<>("windows", String.class, PWindow.class));
        waiting = getRuntimeContext().getMapState(new MapStateDescriptor<>("waiting", String.class, CandidateRow.class));
        cleanup = getRuntimeContext().getMapState(new MapStateDescriptor<>("cleanup",
            org.apache.flink.api.common.typeinfo.Types.LONG,
            org.apache.flink.api.common.typeinfo.Types.LIST(org.apache.flink.api.common.typeinfo.Types.STRING)));
    }

    private static String key(String seed, long t) { return seed + "|" + t; }

    @Override public void processElement1(CandidateRow c, Context ctx, Collector<EewRow> out) throws Exception {
        if (!emit(c, out)) {
            waiting.put(c.candidateId, c);
            forget(c.stateEventMs, "c" + c.candidateId, ctx);
        }
    }

    @Override public void processElement2(PWindow w, Context ctx, Collector<EewRow> out) throws Exception {
        windows.put(key(w.seedId, w.triggerMs), w);
        forget(w.triggerMs, "w" + key(w.seedId, w.triggerMs), ctx);
        List<String> done = new ArrayList<>();
        for (CandidateRow c : waiting.values())
            for (int i = 0; i < 3; i++)
                if (c.stations.get(i).equals(w.seedId) && c.stationTimes.get(i) == w.triggerMs && emit(c, out)) done.add(c.candidateId);
        for (String id : done) waiting.remove(id);
    }

    private boolean emit(CandidateRow c, Collector<EewRow> out) throws Exception {
        double pd = 0, tauc = 0;
        EewRow r = new EewRow();
        for (int i = 0; i < 3; i++) {
            PWindow w = windows.get(key(c.stations.get(i), c.stationTimes.get(i)));
            if (w == null) return false;
            pd += Math.log10(Math.max(w.pd, 1e-12)) / 3;
            tauc += w.tauc / 3;
            r.thirdChunkArrivalWallMs = Math.max(r.thirdChunkArrivalWallMs, w.lastChunkArrivalWallMs);
            r.readyWallMs = Math.max(r.readyWallMs, w.readyWallMs);
        }
        double[] a = stations.get(c.stations.get(0));
        double dist = 0;
        for (int i = 1; i < 3; i++) {
            double[] b = stations.get(c.stations.get(i));
            dist += Math.log10(1 + Dsp.distanceKm(a[0], a[1], b[0], b[1])) / 2;
        }
        r.candidateId = c.candidateId;
        r.eventMs = c.stationTimes.get(2) + WINDOW;
        r.stations = new ArrayList<>(c.stations.subList(0, 3));
        r.triggerTimes = new ArrayList<>(c.stationTimes.subList(0, 3));
        r.features = new HashMap<>(Map.of("mean_log10_pd", pd, "mean_tauc", tauc, "mean_log_dist", dist));
        out.collect(r);
        return true;
    }

    private void forget(long t, String what, Context ctx) throws Exception {
        long at = (t / 60_000 + 1) * 60_000 + KEEP;
        List<String> l = cleanup.get(at);
        if (l == null) { l = new ArrayList<>(); ctx.timerService().registerEventTimeTimer(at); }
        l.add(what);
        cleanup.put(at, l);
    }

    @Override public void onTimer(long ts, OnTimerContext ctx, Collector<EewRow> out) throws Exception {
        List<String> l = cleanup.get(ts);
        if (l == null) return;
        for (String s : l) if (s.charAt(0) == 'w') windows.remove(s.substring(1)); else waiting.remove(s.substring(1));
        cleanup.remove(ts);
    }
}
