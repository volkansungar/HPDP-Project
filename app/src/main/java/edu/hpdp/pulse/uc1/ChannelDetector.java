package edu.hpdp.pulse.uc1;

import edu.hpdp.seismo.Dsp;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * UC1 for one channel: reorder buffer, band-pass, STA/LTA, triggers.
 * Engine-independent: the live and bounded runs both call offer() per chunk and
 * advance() when event time moves (chunk ends and heartbeats).
 */
public final class ChannelDetector implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Offer { ACCEPTED, DUPLICATE, TOO_LATE }

    /** ratio: at ON the ratio that crossed the threshold, at OFF the peak since ON. */
    public record Trigger(String kind, long timeMs, double peakRatio) implements Serializable {}

    public record Chunk(long startMs, double samplingRate, int[] samples, long arrivalWallMs) implements Serializable {
        public Chunk(long startMs, double samplingRate, int[] samples) { this(startMs, samplingRate, samples, 0); }
        public long endMs() { return startMs + Math.round(samples.length * 1000.0 / samplingRate); }
    }

    /** The first WINDOW_SAMPLES of ground velocity from a trigger on (UC4); dropped if a gap interrupts it. */
    public static final class Window implements Serializable {
        public long triggerMs, lastArrivalWallMs;
        public double[] velocity = new double[WINDOW_SAMPLES];
        int n;
    }
    static final int WINDOW_SAMPLES = 300;

    private final Uc1Config cfg;
    private final double sensitivity;
    private final TreeMap<Long, Chunk> buffer = new TreeMap<>();
    /** Recently seen chunk starts; pruned past dedupHorizonMs so state stays bounded. */
    private final TreeSet<Long> seen = new TreeSet<>();
    private Dsp.SosState filter = Dsp.bandpassInit();
    private Dsp.StaLtaState stalta = new Dsp.StaLtaState();
    private final ArrayList<Window> collecting = new ArrayList<>();
    private final ArrayList<Window> complete = new ArrayList<>();
    private double peak;
    private boolean started;
    private long lastEndMs;

    public long duplicates, tooLate, resets, gapMs;

    public ChannelDetector(Uc1Config cfg, double sensitivity) {
        this.cfg = cfg;
        this.sensitivity = sensitivity;
    }

    public Offer offer(Chunk c) {
        if (!seen.add(c.startMs())) { duplicates++; return Offer.DUPLICATE; }
        if (started && c.startMs() < lastEndMs) { tooLate++; return Offer.TOO_LATE; }
        buffer.put(c.startMs(), c);
        return Offer.ACCEPTED;
    }

    /** Releases, in order, every chunk with end + lateness <= eventTimeMs. */
    public List<Trigger> advance(long eventTimeMs) {
        List<Trigger> out = new ArrayList<>();
        while (!buffer.isEmpty() && buffer.firstEntry().getValue().endMs() + cfg.latenessMs() <= eventTimeMs) {
            process(buffer.pollFirstEntry().getValue(), out);
        }
        if (started) seen.headSet(lastEndMs - cfg.dedupHorizonMs()).clear();
        return out;
    }

    /** Windows completed since the last call. */
    public List<Window> takeWindows() {
        if (complete.isEmpty()) return List.of();
        List<Window> l = new ArrayList<>(complete);
        complete.clear();
        return l;
    }

    /** Event time at which the next buffered chunk is due, or Long.MAX_VALUE. */
    public long nextDueMs() {
        return buffer.isEmpty() ? Long.MAX_VALUE : buffer.firstEntry().getValue().endMs() + cfg.latenessMs();
    }

    private void process(Chunk c, List<Trigger> out) {
        if (started && c.startMs() > lastEndMs) {
            long gap = c.startMs() - lastEndMs;
            gapMs += gap;
            collecting.clear();
            if (gap > cfg.maxGapMs()) {
                filter = Dsp.bandpassInit();
                stalta = new Dsp.StaLtaState();
                resets++;
            }
        }
        double[] counts = new double[c.samples().length];
        for (int i = 0; i < counts.length; i++) counts[i] = c.samples()[i];
        double[] velocity = Dsp.countsToVelocity(counts, sensitivity);
        double[] r = Dsp.recursiveStaLta(Dsp.bandpass(velocity, filter), stalta, c.samplingRate());
        for (Window w : collecting) collect(w, velocity, 0, c);
        double dt = 1000.0 / c.samplingRate();
        for (int i = 0; i < r.length; i++) {
            long t = c.startMs() + Math.round(i * dt);
            if (!stalta.on && r[i] > cfg.onThreshold()) {
                stalta.on = true;
                peak = r[i];
                out.add(new Trigger("TRIGGER_ON", t, r[i]));
                Window w = new Window();
                w.triggerMs = t;
                collecting.add(w);
                collect(w, velocity, i, c);
            } else if (stalta.on) {
                peak = Math.max(peak, r[i]);
                if (r[i] < cfg.offThreshold()) {
                    stalta.on = false;
                    out.add(new Trigger("TRIGGER_OFF", t, peak));
                }
            }
        }
        collecting.removeIf(w -> w.n == WINDOW_SAMPLES && complete.add(w));
        started = true;
        lastEndMs = c.endMs();
    }

    private static void collect(Window w, double[] v, int from, Chunk c) {
        int k = Math.min(v.length - from, WINDOW_SAMPLES - w.n);
        System.arraycopy(v, from, w.velocity, w.n, k);
        w.n += k;
        if (k > 0) w.lastArrivalWallMs = Math.max(w.lastArrivalWallMs, c.arrivalWallMs());
    }
}
