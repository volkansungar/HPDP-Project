package edu.hpdp.pulse.io;

public class TriggerRow {
    public String triggerId, seedId, kind;
    public long eventMs, emittedWallMs;
    public double peakRatio;

    public TriggerRow() {}
}
