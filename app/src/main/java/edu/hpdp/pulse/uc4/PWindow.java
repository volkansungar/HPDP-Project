package edu.hpdp.pulse.uc4;

/** Pd and tau-c of the 3 s after one trigger, with the wall times at which the data arrived and was complete. */
public class PWindow {
    public String seedId;
    public long triggerMs, lastChunkArrivalWallMs, readyWallMs;
    public double pd, tauc;

    public PWindow() {}
}
