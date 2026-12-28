package edu.hpdp.seismo;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/**
 * Runs the shared test vectors against the Java helpers.
 * Usage: java edu.hpdp.seismo.VectorTest <test_vectors dir> [<fixtures dir>]
 * Exits with status 1 on any mismatch. No dependencies (tiny JSON reader below).
 */
public final class VectorTest {
    static int failures = 0;

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args.length > 0 ? args[0] : "test_vectors");
        bandpass(read(dir.resolve("bandpass.json")));
        stalta(read(dir.resolve("stalta.json")));
        pdTauc(read(dir.resolve("pd_tauc.json")));
        distance(read(dir.resolve("distance.json")));
        counts(read(dir.resolve("counts_to_velocity.json")));
        if (args.length > 1) phase(Path.of(args[1]));
        System.out.println(failures == 0 ? "ALL TEST VECTORS PASS" : failures + " FAILURES");
        System.exit(failures == 0 ? 0 : 1);
    }

    static void check(String what, double got, double exp, double tol) {
        double scale = Math.max(1e-300, Math.abs(exp));
        if (!(Math.abs(got - exp) / scale <= tol || Math.abs(got - exp) <= 1e-15)) {
            failures++;
            if (failures < 20) System.out.printf("FAIL %s: got %.17g expected %.17g%n", what, got, exp);
        }
    }

    static void bandpass(Map<String, Object> v) {
        double[] x = arr(v.get("input")), exp = arr(v.get("expected"));
        double tol = num(v.get("tolerance_rel"));
        Dsp.SosState s = Dsp.bandpassInit();
        int k = 0, i = 0;
        for (Object p : (List<?>) v.get("pieces")) {
            int n = (int) num(p);
            double[] y = Dsp.bandpass(Arrays.copyOfRange(x, k, k + n), s);
            for (double yi : y) { check("bandpass[" + i + "]", yi, exp[i], tol); i++; }
            k += n;
        }
        System.out.println("bandpass: " + i + " samples checked");
    }

    static void stalta(Map<String, Object> v) {
        double[] x = arr(v.get("input")), exp = arr(v.get("expected_ratios"));
        double tol = num(v.get("tolerance_rel"));
        long t0 = (long) num(v.get("t0_ms"));
        Dsp.StaLtaState s = new Dsp.StaLtaState();
        List<Dsp.Trigger> ev = new ArrayList<>();
        int k = 0;
        for (Object p : (List<?>) v.get("pieces")) {
            int n = (int) num(p);
            double[] r = Dsp.recursiveStaLta(Arrays.copyOfRange(x, k, k + n), s, Dsp.SAMPLING_RATE);
            ev.addAll(Dsp.triggers(r, s, t0 + k * 10L, Dsp.SAMPLING_RATE));
            for (int i = 0; i < n; i++) check("stalta[" + (k + i) + "]", r[i], exp[k + i], tol);
            k += n;
        }
        List<?> ee = (List<?>) v.get("expected_events");
        if (ee.size() != ev.size()) { failures++; System.out.println("FAIL trigger count " + ev.size() + " vs " + ee.size()); }
        for (int i = 0; i < Math.min(ee.size(), ev.size()); i++) {
            Map<?, ?> e = (Map<?, ?>) ee.get(i);
            if (!e.get("kind").equals(ev.get(i).kind()) || (long) num(e.get("time_ms")) != ev.get(i).timeMs()) {
                failures++; System.out.println("FAIL trigger " + i + ": " + ev.get(i));
            }
        }
        System.out.println("stalta: " + k + " ratios, " + ev.size() + " triggers checked");
    }

    static void pdTauc(Map<String, Object> v) {
        double tol = num(v.get("tolerance_rel"));
        int n = 0;
        for (Object o : (List<?>) v.get("cases")) {
            Map<?, ?> c = (Map<?, ?>) o;
            double[] r = Dsp.pdTauc(arr(c.get("velocity")), Dsp.SAMPLING_RATE);
            check("pd", r[0], num(c.get("expected_pd_m")), tol);
            check("tauc", r[1], num(c.get("expected_tauc_s")), tol);
            n++;
        }
        System.out.println("pd_tauc: " + n + " cases checked");
    }

    static void distance(Map<String, Object> v) {
        double tol = num(v.get("tolerance_rel"));
        for (Object o : (List<?>) v.get("cases")) {
            Map<?, ?> c = (Map<?, ?>) o;
            double[] a = arr(c.get("a")), b = arr(c.get("b"));
            check("distance", Dsp.distanceKm(a[0], a[1], b[0], b[1]), num(c.get("expected_km")), tol);
        }
        System.out.println("distance: checked");
    }

    static void counts(Map<String, Object> v) {
        double[] y = Dsp.countsToVelocity(arr(v.get("input")), num(v.get("sensitivity")));
        double[] e = arr(v.get("expected"));
        for (int i = 0; i < y.length; i++) check("counts", y[i], e[i], num(v.get("tolerance_rel")));
        System.out.println("counts_to_velocity: checked");
    }

    static void phase(Path fixtures) throws Exception {
        Path f = fixtures.resolve("phase_38583335.phase");
        Map<String, Object> exp = read(fixtures.resolve("phase_38583335.expected.json"));
        StpPhase.Event e = StpPhase.parse(Files.readString(f));
        if (e.originMs() != (long) num(exp.get("origin_ms"))) { failures++; System.out.println("FAIL phase origin"); }
        if (e.picks().size() != (int) num(exp.get("n_picks"))) { failures++; System.out.println("FAIL phase picks"); }
        Map<?, ?> p0 = (Map<?, ?>) ((List<?>) exp.get("first_picks")).get(0);
        StpPhase.Pick p = e.picks().get(0);
        if (!p.station().equals(p0.get("station")) || e.pickMs(p) != (long) num(p0.get("pick_ms"))) {
            failures++; System.out.println("FAIL phase first pick");
        }
        System.out.println("stp_phase: " + e.picks().size() + " picks checked");
    }

    // ---------------------------------------------------------------- tiny JSON reader
    static Map<String, Object> read(Path p) throws Exception {
        @SuppressWarnings("unchecked") Map<String, Object> m = (Map<String, Object>) new Json(Files.readString(p)).value();
        return m;
    }
    static double num(Object o) { return ((Number) o).doubleValue(); }
    static double[] arr(Object o) {
        List<?> l = (List<?>) o; double[] a = new double[l.size()];
        for (int i = 0; i < a.length; i++) a[i] = num(l.get(i));
        return a;
    }

    static final class Json {
        final String s; int i = 0;
        Json(String s) { this.s = s; }
        Object value() {
            ws(); char c = s.charAt(i);
            if (c == '{') { i++; Map<String, Object> m = new LinkedHashMap<>(); ws();
                if (s.charAt(i) == '}') { i++; return m; }
                while (true) { ws(); String k = str(); ws(); i++; m.put(k, value()); ws(); if (s.charAt(i++) == '}') return m; } }
            if (c == '[') { i++; List<Object> l = new ArrayList<>(); ws();
                if (s.charAt(i) == ']') { i++; return l; }
                while (true) { l.add(value()); ws(); if (s.charAt(i++) == ']') return l; } }
            if (c == '"') return str();
            if (s.startsWith("true", i)) { i += 4; return Boolean.TRUE; }
            if (s.startsWith("false", i)) { i += 5; return Boolean.FALSE; }
            if (s.startsWith("null", i)) { i += 4; return null; }
            if (s.startsWith("NaN", i)) { i += 3; return Double.NaN; }
            int j = i; while (i < s.length() && "+-0123456789.eE".indexOf(s.charAt(i)) >= 0) i++;
            return Double.parseDouble(s.substring(j, i));
        }
        String str() { StringBuilder b = new StringBuilder(); i++;
            while (s.charAt(i) != '"') { char c = s.charAt(i++); if (c == '\\') { char e = s.charAt(i++);
                b.append(switch (e) { case 'n' -> '\n'; case 't' -> '\t'; case 'u' -> { char u = (char) Integer.parseInt(s.substring(i, i + 4), 16); i += 4; yield u; } default -> e; }); }
                else b.append(c); }
            i++; return b.toString(); }
        void ws() { while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++; }
    }
}
