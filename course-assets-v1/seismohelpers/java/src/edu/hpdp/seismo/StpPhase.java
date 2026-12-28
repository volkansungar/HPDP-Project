package edu.hpdp.seismo;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/** Java twin of seismohelpers.io.parse_stp_phase (SCEDC STP Phase files). */
public final class StpPhase {
    public record Pick(String network, String station, String channel, String location, double lat, double lon,
                       double elevM, String phase, double weight, double distanceKm, double travelTimeS) {}
    public record Event(String eventId, String eventType, long originMs, double lat, double lon, double depthKm,
                        double magnitude, String magType, List<Pick> picks) {
        public long pickMs(Pick p) { return originMs + Math.round(p.travelTimeS() * 1000); }
    }

    private static final DateTimeFormatter F = DateTimeFormatter.ofPattern("yyyy/MM/dd,HH:mm:ss.SSS");

    public static Event parse(String text) {
        List<String> lines = new ArrayList<>();
        for (String l : text.split("\\R")) if (!l.isBlank()) lines.add(l);
        String[] h = lines.get(0).trim().split("\\s+");
        String ts = h[3];
        int dot = ts.indexOf('.');
        String frac = dot < 0 ? "000" : (ts.substring(dot + 1) + "000").substring(0, 3);
        String base = dot < 0 ? ts : ts.substring(0, dot);
        long origin = LocalDateTime.parse(base + "." + frac, F).toInstant(ZoneOffset.UTC).toEpochMilli();
        List<Pick> picks = new ArrayList<>();
        for (int i = 1; i < lines.size(); i++) {
            String[] f = lines.get(i).trim().split("\\s+");
            if (f.length < 13) continue;
            picks.add(new Pick(f[0], f[1], f[2], f[3].equals("--") ? "" : f[3], Double.parseDouble(f[4]),
                    Double.parseDouble(f[5]), Double.parseDouble(f[6]), f[7], Double.parseDouble(f[10]),
                    Double.parseDouble(f[11]), Double.parseDouble(f[12])));
        }
        return new Event(h[0], h[1], origin, Double.parseDouble(h[4]), Double.parseDouble(h[5]),
                Double.parseDouble(h[6]), Double.parseDouble(h[7]), h[8], picks);
    }
}
