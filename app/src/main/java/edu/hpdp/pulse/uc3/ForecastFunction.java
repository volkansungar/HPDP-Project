package edu.hpdp.pulse.uc3;

import edu.hpdp.pulse.io.PredictionRow;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;

/** Scores every profile with each requested model version; stateless, so forecasts are never rewritten. */
public class ForecastFunction extends RichFlatMapFunction<Profile, PredictionRow> {
    private final List<String> versions;
    private final long predictFromMs, warmupUntilMs;
    private transient Map<String, ForecastModel> models;
    private transient Map<String, Cells.Cell> cells;

    public ForecastFunction(List<String> versions, long predictFromMs, long warmupUntilMs) {
        this.versions = versions; this.predictFromMs = predictFromMs; this.warmupUntilMs = warmupUntilMs;
    }

    @Override public void open(OpenContext c) throws Exception {
        cells = Cells.load();
        models = new LinkedHashMap<>();
        for (String v : versions) models.put(v, new ForecastModel(v));
    }

    @Override public void flatMap(Profile p, Collector<PredictionRow> out) {
        if (p.slotMs < predictFromMs) return;
        for (var m : models.entrySet()) {
            PredictionRow r = new PredictionRow();
            r.modelName = "forecast_m3_7d"; r.modelVersion = m.getKey();
            r.entityId = p.cell; r.features = p.features(); r.eventMs = p.slotMs;
            r.prediction = m.getValue().predict(r.features);
            r.baseline = ForecastModel.baseRate(cells.get(p.cell).m3PerDay());
            r.isWarmup = p.slotMs < warmupUntilMs;
            r.emittedWallMs = System.currentTimeMillis();
            out.collect(r);
        }
    }
}
