package edu.hpdp.pulse.uc3;

import java.util.*;

/** Features of one cell at one slot tick, and later its label. */
public class Profile {
    public String cell;
    public long slotMs;
    public int n1d, n7d, n30d, nM3_30d;
    public double maxMag7d, hoursSinceM3, rateRatio7d, faultKm;

    public Profile() {}

    public Map<String, Double> features() {
        Map<String, Double> f = new LinkedHashMap<>();
        f.put("n_1d", (double) n1d); f.put("n_7d", (double) n7d); f.put("n_30d", (double) n30d);
        f.put("n_m3_30d", (double) nM3_30d); f.put("max_mag_7d", maxMag7d); f.put("hours_since_m3", hoursSinceM3);
        f.put("rate_ratio_7d", rateRatio7d); f.put("fault_km", faultKm);
        return f;
    }
}
