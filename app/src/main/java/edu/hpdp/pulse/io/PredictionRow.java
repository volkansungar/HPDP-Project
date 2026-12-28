package edu.hpdp.pulse.io;

import java.util.Map;

/** One row of predictions_avro (UC3 and UC4). */
public class PredictionRow {
    public String modelName, modelVersion, entityId;
    public Map<String, Double> features;
    public double prediction;
    public Double baseline, sigma;
    public Boolean alerted;
    public boolean isWarmup;
    public long eventMs, emittedWallMs;
    public Long thirdChunkArrivalWallMs, readyWallMs;

    public PredictionRow() {}
}
