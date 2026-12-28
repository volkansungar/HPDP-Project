package edu.hpdp.pulse.uc3;

import edu.hpdp.pulse.io.CatalogMsg;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Keyed by event_id: turns publications into remove/add changes, so each earthquake counts once, in one cell. */
public class LatestVersionFunction extends KeyedProcessFunction<String, CatalogMsg, CellMsg> {
    private transient ValueState<CellMsg> latest;

    @Override public void open(OpenContext c) {
        latest = getRuntimeContext().getState(new ValueStateDescriptor<>("latest", CellMsg.class));
    }

    @Override public void processElement(CatalogMsg m, Context ctx, Collector<CellMsg> out) throws Exception {
        CellMsg old = latest.value();
        if (old != null && old.version >= m.version) return;   // duplicate or stale publication
        if (old != null && old.cell != null) out.collect(change(CellMsg.REMOVE, old, m.timeMs));
        CellMsg now = new CellMsg(CellMsg.ADD, Cells.of(m.lat, m.lon), m.timeMs);
        now.eventId = m.eventId; now.version = m.version; now.originMs = m.originMs; now.magnitude = m.magnitude;
        if (now.cell != null) out.collect(now);
        latest.update(now);
        // the feed revises an event for at most 7 days
        ctx.timerService().registerEventTimeTimer(m.originMs + 9 * 86_400_000L);
    }

    @Override public void onTimer(long ts, OnTimerContext ctx, Collector<CellMsg> out) { latest.clear(); }

    private static CellMsg change(int kind, CellMsg o, long at) {
        CellMsg c = new CellMsg(kind, o.cell, at);
        c.eventId = o.eventId; c.version = o.version; c.originMs = o.originMs; c.magnitude = o.magnitude;
        return c;
    }
}
