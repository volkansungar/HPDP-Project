package edu.hpdp.pulse.uc3;

import com.fasterxml.jackson.databind.*;
import edu.hpdp.pulse.io.Assets;
import java.io.IOException;
import java.util.*;

/** The 140 fixed region cells and their static values (models/cells_v1.json). */
public final class Cells {
    public record Cell(double faultKm, double m3PerDay, double m15PerWeek, Long lastM3Ms) {}

    private Cells() {}

    /** Same grid as regions.geojson; null outside it. */
    public static String of(double lat, double lon) {
        if (!(lat >= 32 && lat < 37 && lon >= -121 && lon < -114)) return null;
        return String.format(Locale.ROOT, "%.1f_%.1f",
            32 + Math.floor((lat - 32) / 0.5) * 0.5, -121 + Math.floor((lon + 121) / 0.5) * 0.5);
    }

    public static Map<String, Cell> load() throws IOException {
        Map<String, Cell> m = new TreeMap<>();
        for (var e : new ObjectMapper().readTree(Assets.resource("/models/cells_v1.json")).properties()) {
            JsonNode n = e.getValue();
            m.put(e.getKey(), new Cell(n.get("fault_km").asDouble(), n.get("m3_per_day").asDouble(),
                n.get("m15_per_week").asDouble(), n.get("last_m3_ms").isNull() ? null : n.get("last_m3_ms").asLong()));
        }
        return m;
    }
}
