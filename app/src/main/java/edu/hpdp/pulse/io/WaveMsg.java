package edu.hpdp.pulse.io;

/** One record of seis.waveform.chunks: a chunk, or a heartbeat (seedId == null). */
public class WaveMsg {
    public String seedId;
    public long startMs;
    public double samplingRate;
    public int[] samples;
    /** Producer event clock of the partition when this record was read (last heartbeat or chunk end). */
    public long clockMs;
    public long arrivalWallMs;

    public WaveMsg() {}

    public long endMs() { return startMs + Math.round(samples.length * 1000.0 / samplingRate); }
}
