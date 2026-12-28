package edu.hpdp.pulse.uc4;

import com.fasterxml.jackson.databind.*;
import edu.hpdp.pulse.io.*;
import java.util.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;

/** M = intercept + sum(coef * feature), read from models/eew_magnitude_VERSION.json; alert at M >= threshold. */
public class EewModelFunction extends RichFlatMapFunction<EewRow, PredictionRow> {
    private final List<String> versions;
    private transient Map<String, JsonNode> models;

    public EewModelFunction(List<String> versions) { this.versions = versions; }

    @Override public void open(OpenContext c) throws Exception {
        models = new LinkedHashMap<>();
        for (String v : versions) models.put(v, new ObjectMapper().readTree(Assets.resource("/models/eew_magnitude_" + v + ".json")));
    }

    @Override public void flatMap(EewRow e, Collector<PredictionRow> out) {
        for (var m : models.entrySet()) {
            double y = m.getValue().get("intercept").asDouble();
            for (var c : m.getValue().get("coef").properties()) y += c.getValue().asDouble() * e.features.get(c.getKey());
            PredictionRow r = new PredictionRow();
            r.modelName = "eew_magnitude"; r.modelVersion = m.getKey(); r.entityId = e.candidateId; r.features = e.features;
            r.prediction = y; r.alerted = y >= m.getValue().get("alert_threshold").asDouble(); r.eventMs = e.eventMs;
            if (m.getValue().has("sigma")) r.sigma = m.getValue().get("sigma").asDouble();
            r.thirdChunkArrivalWallMs = e.thirdChunkArrivalWallMs; r.readyWallMs = e.readyWallMs;
            r.emittedWallMs = System.currentTimeMillis();
            out.collect(r);
        }
    }
}
