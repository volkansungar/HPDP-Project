package edu.hpdp.pulse.uc3;

import java.io.Serializable;
import java.util.*;

/** Latest known events of one cell, ordered by origin time. Engine-independent. */
public final class CellHistory implements Serializable {
    static final long HOUR = 3_600_000, DAY = 24 * HOUR;
    static final double CAP_HOURS = 8760;

    record Key(long originMs, String id) implements Serializable, Comparable<Key> {
        @Override public int compareTo(Key o) {
            int c = Long.compare(originMs, o.originMs);
            return c != 0 ? c : id.compareTo(o.id);
        }
    }

    private final TreeMap<Key, Double> recent = new TreeMap<>();   // every magnitude, 31 days
    private final TreeMap<Key, Double> m3 = new TreeMap<>();       // M >= 3, 366 days
    private Long seedM3;

    public CellHistory(Long seedM3) { this.seedM3 = seedM3; }

    public void add(String id, long origin, double mag) {
        Key k = new Key(origin, id);
        recent.put(k, mag);
        if (mag >= 3) m3.put(k, mag);
    }

    public void remove(String id, long origin) {
        Key k = new Key(origin, id);
        recent.remove(k);
        m3.remove(k);
    }

    public Profile profile(String cell, long t, Cells.Cell s) {
        recent.headMap(new Key(t - 31 * DAY, "")).clear();
        m3.headMap(new Key(t - 366 * DAY, "")).clear();
        Profile p = new Profile();
        p.cell = cell; p.slotMs = t; p.faultKm = s.faultKm();
        for (var e : recent.tailMap(new Key(t - 30 * DAY + 1, ""), true).entrySet()) {   // origin in (t - 30 d, t]
            long o = e.getKey().originMs();
            if (o > t) break;
            double m = e.getValue();
            if (o > t - 7 * DAY) p.maxMag7d = Math.max(p.maxMag7d, m);
            if (m < 1.5) continue;
            p.n30d++;
            if (o > t - 7 * DAY) p.n7d++;
            if (o > t - DAY) p.n1d++;
            if (m >= 3) p.nM3_30d++;
        }
        Key last = m3.floorKey(new Key(t, "\uffff"));
        long origin = Math.max(last == null ? Long.MIN_VALUE / 2 : last.originMs(), seedM3 == null ? Long.MIN_VALUE / 2 : seedM3);
        p.hoursSinceM3 = Math.min(CAP_HOURS, (t - origin) / (double) HOUR);
        // cells with almost no history: at least one M >= 1.5 per year, to keep the ratio finite
        p.rateRatio7d = p.n7d / Math.max(s.m15PerWeek(), 7 / 365.25);
        return p;
    }

    /** 1 if an M >= 3 has its origin in (t, t + 7 days]. */
    public int label(long t) {
        Key k = m3.ceilingKey(new Key(t + 1, ""));
        return k != null && k.originMs() <= t + 7 * DAY ? 1 : 0;
    }
}
