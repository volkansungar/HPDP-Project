package edu.hpdp.pulse.uc3;

import com.fasterxml.jackson.databind.*;
import edu.hpdp.pulse.io.Assets;
import java.io.IOException;
import java.util.*;

/** Logistic regression read from models/forecast_m3_7d_VERSION.json: transform, standardise, weigh, squash. */
public final class ForecastModel {
    private final String[] names, transforms;
    private final double[] mean, scale, coef;
    private final double intercept;

    public ForecastModel(String version) throws IOException {
        JsonNode n = new ObjectMapper().readTree(Assets.resource("/models/forecast_m3_7d_" + version + ".json"));
        int k = n.get("features").size();
        names = new String[k]; transforms = new String[k]; mean = new double[k]; scale = new double[k]; coef = new double[k];
        for (int i = 0; i < k; i++) {
            JsonNode f = n.get("features").get(i);
            names[i] = f.get("name").asText(); transforms[i] = f.get("transform").asText();
            mean[i] = f.get("mean").asDouble(); scale[i] = f.get("scale").asDouble(); coef[i] = f.get("coef").asDouble();
        }
        intercept = n.get("intercept").asDouble();
    }

    public double predict(Map<String, Double> f) {
        double z = intercept;
        for (int i = 0; i < names.length; i++) {
            double x = f.get(names[i]);
            if (transforms[i].equals("log1p")) x = Math.log1p(x);
            z += coef[i] * (x - mean[i]) / scale[i];
        }
        return 1 / (1 + Math.exp(-z));
    }

    /** Base rate: 1 - exp(-7 lambda). */
    public static double baseRate(double m3PerDay) { return -Math.expm1(-7 * m3PerDay); }
}
