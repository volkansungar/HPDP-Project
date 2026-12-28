package edu.hpdp.pulse.io;

public class HealthRow {
    public String seedId;
    public long minuteMs, meanDelayMs;
    public int chunks, duplicates, tooLate;
    public double gapSeconds;

    public HealthRow() {}
}
