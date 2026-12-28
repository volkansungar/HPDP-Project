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

    public record Chunk(long startMs, double samplingRate, int[] samples) implements Serializable {
        public long endMs() { return startMs + Math.round(samples.length * 1000.0 / samplingRate); }
    }

    private final Uc1Config cfg;
    private final double sensitivity;
    private final TreeMap<Long, Chunk> buffer = new TreeMap<>();
    /** Recently seen chunk starts; pruned past dedupHorizonMs so state stays bounded. */
    private final TreeSet<Long> seen = new TreeSet<>();
    private Dsp.SosState filter = Dsp.bandpassInit();
    private Dsp.StaLtaState stalta = new Dsp.StaLtaState();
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

    /** Event time at which the next buffered chunk is due, or Long.MAX_VALUE. */
    public long nextDueMs() {
        return buffer.isEmpty() ? Long.MAX_VALUE : buffer.firstEntry().getValue().endMs() + cfg.latenessMs();
    }

    private void process(Chunk c, List<Trigger> out) {
        if (started && c.startMs() > lastEndMs) {
            long gap = c.startMs() - lastEndMs;
            gapMs += gap;
            if (gap > cfg.maxGapMs()) {
                filter = Dsp.bandpassInit();
                stalta = new Dsp.StaLtaState();
                resets++;
            }
        }
        double[] counts = new double[c.samples().length];
        for (int i = 0; i < counts.length; i++) counts[i] = c.samples()[i];
        double[] r = Dsp.recursiveStaLta(
            Dsp.bandpass(Dsp.countsToVelocity(counts, sensitivity), filter), stalta, c.samplingRate());
        double dt = 1000.0 / c.samplingRate();
        for (int i = 0; i < r.length; i++) {
            long t = c.startMs() + Math.round(i * dt);
            if (!stalta.on && r[i] > cfg.onThreshold()) {
                stalta.on = true;
                peak = r[i];
                out.add(new Trigger("TRIGGER_ON", t, r[i]));
            } else if (stalta.on) {
                peak = Math.max(peak, r[i]);
                if (r[i] < cfg.offThreshold()) {
                    stalta.on = false;
                    out.add(new Trigger("TRIGGER_OFF", t, peak));
                }
            }
        }
        started = true;
        lastEndMs = c.endMs();
    }
}
