package edu.hpdp.pulse.uc3;

/** What a cell receives: an event version to add, one to remove, or a slot tick. */
public class CellMsg {
    public static final int REMOVE = 0, ADD = 1, TICK = 2;   // also the order of handling at equal times
    public String cell, eventId;
    public int kind, version;
    public long timeMs, originMs;
    public double magnitude;

    public CellMsg() {}

    public CellMsg(int kind, String cell, long timeMs) { this.kind = kind; this.cell = cell; this.timeMs = timeMs; }
}
