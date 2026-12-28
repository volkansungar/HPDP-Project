package edu.hpdp.seismo;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Java twin of seismohelpers.dsp (Python). Same coefficients, same order of
 * operations; must reproduce test_vectors/*.json. No external dependencies,
 * so it drops into Kafka Streams or Flink jobs as plain source.
 * State classes are small and Serializable so they fit keyed state stores.
 */
public final class Dsp {
    private Dsp() {}

    public static final double SAMPLING_RATE = 100.0;
    public static final double STA_SECONDS = 1.0, LTA_SECONDS = 30.0;
    public static final double TRIGGER_ON = 4.0, TRIGGER_OFF = 1.5;

    /** butter(2, [1, 20], btype="band", fs=100, output="sos"): b0 b1 b2 a0 a1 a2 per row. */
    public static final double[][] BANDPASS_SOS = {
        {0.1906166000974976, 0.3812332001949952, 0.1906166000974976, 1.0, -0.42353116456830175, 0.2257098675420977},
        {1.0, -2.0, 1.0, 1.0, -1.9115512375082104, 0.9156533004832735},
    };
    /** butter(2, 0.075, btype="high", fs=100, output="sos"). */
    public static final double[][] HIGHPASS_SOS = {
        {0.9966733832723361, -1.9933467665446722, 0.9966733832723361, 1.0, -1.9933357001352032, 0.9933578329541415},
    };

    /** Direct-form II transposed state: two numbers per section. */
    public static final class SosState implements Serializable {
        public final double[][] z;
        public SosState(int sections) { z = new double[sections][2]; }
    }

    public static SosState bandpassInit() { return new SosState(BANDPASS_SOS.length); }

    public static double[] sosFilter(double[][] sos, double[] x, SosState s) {
        double[] y = x.clone();
        for (int k = 0; k < sos.length; k++) {
            double b0 = sos[k][0], b1 = sos[k][1], b2 = sos[k][2], a1 = sos[k][4], a2 = sos[k][5];
            double z0 = s.z[k][0], z1 = s.z[k][1];
            for (int i = 0; i < y.length; i++) {
                double xi = y[i];
                double yi = b0 * xi + z0;
                z0 = b1 * xi - a1 * yi + z1;
                z1 = b2 * xi - a2 * yi;
                y[i] = yi;
            }
            s.z[k][0] = z0; s.z[k][1] = z1;
        }
        return y;
    }

    public static double[] bandpass(double[] x, SosState s) { return sosFilter(BANDPASS_SOS, x, s); }

    public static final class StaLtaState implements Serializable {
        public double sta, lta; public long n; public boolean on;
    }

    /** Recursive STA/LTA; ratio is 0.0 until 30 s have been seen since the last reset. */
    public static double[] recursiveStaLta(double[] x, StaLtaState s, double fs) {
        double csta = 1.0 / (STA_SECONDS * fs), clta = 1.0 / (LTA_SECONDS * fs);
        long nlta = (long) (LTA_SECONDS * fs);
        double[] out = new double[x.length];
        double sta = s.sta, lta = s.lta; long n = s.n;
        for (int i = 0; i < x.length; i++) {
            double e = x[i] * x[i];
            sta = csta * e + (1.0 - csta) * sta;
            lta = clta * e + (1.0 - clta) * lta;
            n++;
            out[i] = (n > nlta && lta > 0.0) ? sta / lta : 0.0;
        }
        s.sta = sta; s.lta = lta; s.n = n;
        return out;
    }

    public record Trigger(String kind, long timeMs, double ratio) {}

    public static List<Trigger> triggers(double[] ratios, StaLtaState s, long firstSampleMs, double fs) {
        List<Trigger> ev = new ArrayList<>();
        double dt = 1000.0 / fs;
        for (int i = 0; i < ratios.length; i++) {
            long t = firstSampleMs + Math.round(i * dt);
            double r = ratios[i];
            if (!s.on && r > TRIGGER_ON) { s.on = true; ev.add(new Trigger("TRIGGER_ON", t, r)); }
            else if (s.on && r < TRIGGER_OFF) { s.on = false; ev.add(new Trigger("TRIGGER_OFF", t, r)); }
        }
        return ev;
    }

    public static double[] countsToVelocity(double[] counts, double sensitivity) {
        double[] v = new double[counts.length];
        for (int i = 0; i < counts.length; i++) v[i] = counts[i] / sensitivity;
        return v;
    }

    /** Returns {pd_m, tauc_s}. */
    public static double[] pdTauc(double[] velocity, double fs) {
        if (velocity.length < 2) throw new IllegalArgumentException("need at least two samples");
        double mean = 0; for (double x : velocity) mean += x; mean /= velocity.length;
        double dt = 1.0 / fs, acc = 0;
        double[] u = new double[velocity.length];
        for (int i = 0; i < velocity.length; i++) { acc += (velocity[i] - mean) * dt; u[i] = acc; }
        u = sosFilter(HIGHPASS_SOS, u, new SosState(HIGHPASS_SOS.length));
        double pd = 0; for (double x : u) pd = Math.max(pd, Math.abs(x));
        double num = 0, den = 0;
        for (int i = 1; i < u.length; i++) { num += u[i] * u[i]; double d = (u[i] - u[i - 1]) / dt; den += d * d; }
        num *= dt; den *= dt;
        double tauc = den > 0 ? 2.0 * Math.PI * Math.sqrt(num / den) : Double.NaN;
        return new double[]{pd, tauc};
    }

    public static double distanceKm(double lat1, double lon1, double lat2, double lon2) {
        double r = 6371.0, p1 = Math.toRadians(lat1), p2 = Math.toRadians(lat2);
        double dp = p2 - p1, dl = Math.toRadians(lon2 - lon1);
        double h = Math.pow(Math.sin(dp / 2), 2) + Math.cos(p1) * Math.cos(p2) * Math.pow(Math.sin(dl / 2), 2);
        return 2.0 * r * Math.asin(Math.min(1.0, Math.sqrt(h)));
    }
}
