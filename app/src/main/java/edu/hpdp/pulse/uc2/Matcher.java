package edu.hpdp.pulse.uc2;

import edu.hpdp.pulse.io.CandidateRow;
import edu.hpdp.pulse.io.CatalogMsg;
import edu.hpdp.seismo.Dsp;
import java.io.Serializable;
import java.util.*;

/**
 * One-to-one greedy matching of candidates and catalog events, kept up to date as either side changes.
 * A change re-matches every candidate and event linked to it through possible pairs (at least the
 * ±60 s of the reference rule wherever pairs exist), so the state always equals a full greedy re-match.
 */
public final class Matcher implements Serializable {
    static final long MAX_DT = 30_000, DAY = 86_400_000, KEEP = 9 * DAY;
    static final double MAX_KM = 150;

    static final class Cand implements Serializable {
        CandidateRow row;
        double lat, lon;
        String state = "PENDING_VALIDATION", event;
        int version;
    }
    static final class Ev implements Serializable {
        String id; int version; long origin; double lat, lon;
    }
    private record Pair(double score, Ev e, Cand c) {}

    private final TreeMap<Long, ArrayList<Cand>> cands = new TreeMap<>();
    private final TreeMap<Long, ArrayList<Ev>> events = new TreeMap<>();
    private final HashMap<String, Ev> byId = new HashMap<>();

    public List<CandidateRow> addCandidate(CandidateRow r, double lat, double lon, long now) {
        Cand c = new Cand();
        c.row = r; c.lat = lat; c.lon = lon;
        cands.computeIfAbsent(r.firstTriggerMs, k -> new ArrayList<>()).add(c);
        return rematch(Set.of(c), Set.of(), now);
    }

    public List<CandidateRow> publish(CatalogMsg m, long now) {
        Ev old = byId.get(m.eventId);
        if (old != null && old.version >= m.version) return List.of();
        Set<Cand> seeds = identitySet();
        if (old != null) {
            collect(seeds, identitySet(), List.of(old));   // everything the old location could influence
            events.get(old.origin).remove(old);
            if (events.get(old.origin).isEmpty()) events.remove(old.origin);
        }
        Ev e = new Ev();
        e.id = m.eventId; e.version = m.version; e.origin = m.originMs; e.lat = m.lat; e.lon = m.lon;
        byId.put(e.id, e);
        events.computeIfAbsent(e.origin, k -> new ArrayList<>()).add(e);
        return rematch(seeds, Set.of(e), now);
    }

    /** 24 h after the first trigger: still nothing in the catalog. */
    public List<CandidateRow> expire(long firstTriggerMs, long now) {
        List<CandidateRow> out = new ArrayList<>();
        for (Cand c : cands.getOrDefault(firstTriggerMs, new ArrayList<>()))
            if (c.event == null && !c.state.equals("UNMATCHED")) out.add(move(c, "UNMATCHED", null, now));
        return out;
    }

    public void prune(long now) {
        cands.headMap(now - KEEP).clear();
        var old = events.headMap(now - KEEP);
        old.values().forEach(l -> l.forEach(e -> byId.remove(e.id)));
        old.clear();
    }

    private static double score(Ev e, Cand c) {
        long dt = c.row.firstTriggerMs - e.origin;
        if (dt < 0 || dt > MAX_DT) return Double.NaN;
        double d = Dsp.distanceKm(c.lat, c.lon, e.lat, e.lon);
        return d > MAX_KM ? Double.NaN : dt / (double) MAX_DT + d / MAX_KM;
    }

    /** Grows cs/es to all nodes reachable from the seeds through possible pairs. */
    private void collect(Set<Cand> cs, Set<Ev> es, Collection<Ev> seedEvents) {
        ArrayDeque<Object> todo = new ArrayDeque<>(cs);
        for (Ev e : seedEvents) if (es.add(e)) todo.add(e);
        while (!todo.isEmpty()) {
            Object n = todo.poll();
            if (n instanceof Ev e) {
                for (var l : cands.subMap(e.origin, true, e.origin + MAX_DT, true).values())
                    for (Cand c : l) if (!Double.isNaN(score(e, c)) && cs.add(c)) todo.add(c);
            } else {
                Cand c = (Cand) n;
                for (var l : events.subMap(c.row.firstTriggerMs - MAX_DT, true, c.row.firstTriggerMs, true).values())
                    for (Ev e : l) if (!Double.isNaN(score(e, c)) && es.add(e)) todo.add(e);
            }
        }
    }

    private List<CandidateRow> rematch(Set<Cand> seedC, Set<Ev> seedE, long now) {
        Set<Cand> cs = identitySet();
        cs.addAll(seedC);
        Set<Ev> es = identitySet();
        collect(cs, es, seedE);
        List<Pair> pairs = new ArrayList<>();
        for (Cand c : cs)
            for (var l : events.subMap(c.row.firstTriggerMs - MAX_DT, true, c.row.firstTriggerMs, true).values())
                for (Ev e : l) {
                    double s = score(e, c);
                    if (!Double.isNaN(s)) pairs.add(new Pair(s, e, c));
                }
        pairs.sort(Comparator.comparingDouble(Pair::score).thenComparing(p -> p.e().id).thenComparing(p -> p.c().row.candidateId));
        Map<Cand, Ev> best = new IdentityHashMap<>();
        Set<Ev> used = identitySet();
        for (Pair p : pairs)
            if (!best.containsKey(p.c()) && used.add(p.e())) best.put(p.c(), p.e());

        List<Cand> order = new ArrayList<>(cs);
        order.sort(Comparator.comparingLong((Cand c) -> c.row.firstTriggerMs).thenComparing(c -> c.row.candidateId));
        List<CandidateRow> out = new ArrayList<>();
        for (Cand c : order) {
            Ev e = best.get(c);
            if (e == null) {
                if (c.event != null)   // retracted
                    out.add(move(c, now >= c.row.firstTriggerMs + DAY ? "UNMATCHED" : "PENDING_VALIDATION", null, now));
            } else if (c.event == null) {
                out.add(move(c, "MATCHED", e, now));
            } else if (!c.event.equals(e.id) || c.version != e.version) {
                out.add(move(c, "REVISED", e, now));
            }
        }
        return out;
    }

    private static CandidateRow move(Cand c, String state, Ev e, long now) {
        c.state = state;
        c.event = e == null ? null : e.id;
        c.version = e == null ? 0 : e.version;
        CandidateRow r = new CandidateRow(c.row.candidateId, state, c.row.firstTriggerMs, c.row.stations, c.row.stationTimes, now);
        r.catalogEventId = c.event;
        r.catalogVersion = e == null ? null : e.version;
        return r;
    }

    private static <T> Set<T> identitySet() { return Collections.newSetFromMap(new IdentityHashMap<>()); }
}
