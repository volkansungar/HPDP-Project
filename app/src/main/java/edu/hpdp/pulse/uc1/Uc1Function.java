package edu.hpdp.pulse.uc1;

import edu.hpdp.pulse.io.*;
import java.io.Serializable;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Flink shell around ChannelDetector: keyed state, event-time timers, station health, too-late side output. */
public class Uc1Function extends KeyedProcessFunction<String, WaveMsg, TriggerRow> {
    public static final OutputTag<WaveMsg> TOO_LATE = new OutputTag<>("too-late") {};
    public static final OutputTag<HealthRow> HEALTH = new OutputTag<>("health") {};
    private static final long MINUTE = 60_000;

    /** Everything one channel remembers. */
    public static class State implements Serializable {
        ChannelDetector detector;
        TreeMap<Long, long[]> minutes = new TreeMap<>();   // minute -> chunks, dup, late, coveredMs, delaySum
        long nextHealthMinute = Long.MIN_VALUE;
        long releaseTimer = Long.MAX_VALUE;   // the one pending release timer of this channel
    }

    private final Uc1Config cfg;
    private transient Map<String, Double> sensitivity;
    private transient ValueState<State> state;

    public Uc1Function(Uc1Config cfg) {
        this.cfg = cfg;
    }

    @Override public void open(OpenContext c) throws Exception {
        sensitivity = new HashMap<>();
        List<String> lines = Assets.lines("stations.csv");
        List<String> h = List.of(lines.get(0).trim().split(","));
        int id = h.indexOf("seed_id"), s = h.indexOf("sensitivity_counts_per_m_s");
        for (String l : lines.subList(1, lines.size())) {
            String[] f = l.trim().split(",");
            sensitivity.put(f[id], Double.parseDouble(f[s]));
        }
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("channel", State.class));
    }

    @Override public void processElement(WaveMsg m, Context ctx, Collector<TriggerRow> out) throws Exception {
        State s = state.value();
        if (s == null) {
            s = new State();
            s.detector = new ChannelDetector(cfg, sensitivity.get(m.seedId));
            s.nextHealthMinute = Math.floorDiv(m.startMs, MINUTE) * MINUTE;
            ctx.timerService().registerEventTimeTimer(healthDue(s.nextHealthMinute));
        }
        // Release what the partition clock already made due, so the too-late verdict does not depend on
        // how other partitions interleave. The watermark never runs ahead of this clock.
        emit(s.detector.advance(m.clockMs), m.seedId, out);
        ChannelDetector.Offer o = s.detector.offer(new ChannelDetector.Chunk(m.startMs, m.samplingRate, m.samples));

        long minute = Math.max(Math.floorDiv(m.startMs, MINUTE) * MINUTE, s.nextHealthMinute);
        long[] h = s.minutes.computeIfAbsent(minute, k -> new long[5]);
        h[0]++;
        h[4] += Math.max(0, m.clockMs - m.endMs());
        switch (o) {
            case DUPLICATE -> h[1]++;
            case TOO_LATE -> { h[2]++; ctx.output(TOO_LATE, m); }
            case ACCEPTED -> h[3] += m.endMs() - m.startMs;
        }
        scheduleRelease(s, ctx);
        state.update(s);
    }

    @Override public void onTimer(long ts, OnTimerContext ctx, Collector<TriggerRow> out) throws Exception {
        State s = state.value();
        emit(s.detector.advance(ts), ctx.getCurrentKey(), out);
        if (ts >= s.releaseTimer) s.releaseTimer = Long.MAX_VALUE;
        scheduleRelease(s, ctx);
        boolean ended = ctx.timerService().currentWatermark() == Long.MAX_VALUE;
        // After the end of a bounded run only minutes that really have data are flushed.
        while (healthDue(s.nextHealthMinute) <= ts && !(ended && s.minutes.isEmpty())) {
            long[] h = s.minutes.remove(s.nextHealthMinute);
            if (h == null) h = new long[5];
            HealthRow r = new HealthRow();
            r.seedId = ctx.getCurrentKey();
            r.minuteMs = s.nextHealthMinute;
            r.chunks = (int) h[0]; r.duplicates = (int) h[1]; r.tooLate = (int) h[2];
            r.gapSeconds = Math.max(0, MINUTE - h[3]) / 1000.0;
            r.meanDelayMs = h[0] == 0 ? 0 : h[4] / h[0];
            ctx.output(HEALTH, r);
            s.nextHealthMinute += MINUTE;
            if (!ended || !s.minutes.isEmpty())
                ctx.timerService().registerEventTimeTimer(healthDue(s.nextHealthMinute));
        }
        state.update(s);
    }

    private static void scheduleRelease(State s, Context ctx) {
        long due = s.detector.nextDueMs();
        if (due < s.releaseTimer) {
            ctx.timerService().registerEventTimeTimer(due);
            s.releaseTimer = due;
        }
    }

    private long healthDue(long minute) { return minute + MINUTE + cfg.latenessMs() + 5000; }

    private static void emit(List<ChannelDetector.Trigger> ts, String seed, Collector<TriggerRow> out) {
        for (ChannelDetector.Trigger t : ts) {
            TriggerRow r = new TriggerRow();
            r.seedId = seed; r.kind = t.kind(); r.eventMs = t.timeMs(); r.peakRatio = t.peakRatio();
            r.triggerId = seed + "|" + t.kind() + "|" + t.timeMs();
            r.emittedWallMs = System.currentTimeMillis();
            out.collect(r);
        }
    }
}
