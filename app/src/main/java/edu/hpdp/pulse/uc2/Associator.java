package edu.hpdp.pulse.uc2;

import edu.hpdp.pulse.io.CandidateRow;
import edu.hpdp.seismo.Dsp;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/**
 * Reference association: triggers within windowMs of the first trigger and radiusKm of the first station.
 * Triggers are handled strictly in (time, station) order, so the result does not depend on arrival order.
 * A group becomes a visible candidate at its 3rd station; smaller groups are dropped silently.
 */
public final class Associator implements Serializable {
    public record Trig(long timeMs, String seed) implements Serializable, Comparable<Trig> {
        @Override public int compareTo(Trig o) {
            int c = Long.compare(timeMs, o.timeMs);
            return c != 0 ? c : seed.compareTo(o.seed);
        }
    }

    static final class Group implements Serializable {
        long first;
        ArrayList<String> stations = new ArrayList<>();
        ArrayList<Long> times = new ArrayList<>();
    }

    private final long windowMs;
    private final double radiusKm;
    private final TreeSet<Trig> pending = new TreeSet<>();
    private final ArrayList<Group> open = new ArrayList<>();   // ordered by first trigger

    public Associator(long windowMs, double radiusKm) { this.windowMs = windowMs; this.radiusKm = radiusKm; }

    public void add(long timeMs, String seed) { pending.add(new Trig(timeMs, seed)); }

    /** completeMs: every trigger at or before this time has been added. */
    public List<CandidateRow> advance(long completeMs, Map<String, double[]> stations) {
        List<CandidateRow> out = new ArrayList<>();
        while (!pending.isEmpty() && pending.first().timeMs() <= completeMs) {
            Trig t = pending.pollFirst();
            close(t.timeMs() - 1, out);
            accept(t, stations, out);
        }
        close(completeMs, out);
        return out;
    }

    private void accept(Trig t, Map<String, double[]> st, List<CandidateRow> out) {
        boolean known = false;
        double[] p = st.get(t.seed());
        for (Group g : open) {
            if (g.stations.contains(t.seed())) { known = true; continue; }
            double[] q = st.get(g.stations.get(0));
            if (Dsp.distanceKm(p[0], p[1], q[0], q[1]) > radiusKm) continue;
            g.stations.add(t.seed());
            g.times.add(t.timeMs());
            if (g.stations.size() == 3) out.add(row(g, "PRELIMINARY", t.timeMs()));
            if (g.stations.size() == 4) out.add(row(g, "CONFIRMED", t.timeMs()));
            return;
        }
        if (known) return;   // the same station shaking again inside its own candidate
        Group g = new Group();
        g.first = t.timeMs();
        g.stations.add(t.seed());
        g.times.add(t.timeMs());
        open.add(g);
    }

    private void close(long completeMs, List<CandidateRow> out) {
        while (!open.isEmpty() && open.get(0).first + windowMs <= completeMs) {
            Group g = open.remove(0);
            if (g.stations.size() >= 3)
                out.add(row(g, g.stations.size() >= 4 ? "PENDING_VALIDATION" : "DISCARDED", g.first + windowMs));
        }
    }

    private static CandidateRow row(Group g, String state, long at) {
        return new CandidateRow(id(g.first, g.stations.get(0)), state, g.first, g.stations, g.times, at);
    }

    static String id(long first, String seed) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest((first + "|" + seed).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d, 0, 8);
        } catch (java.security.NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
}
