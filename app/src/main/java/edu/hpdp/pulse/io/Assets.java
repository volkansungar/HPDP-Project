package edu.hpdp.pulse.io;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Small static course files, packaged in the jar so every run names exactly what it used. */
public final class Assets {
    private Assets() {}

    public static List<String> lines(String name) throws IOException {
        return resource("/assets/" + name).lines().toList();
    }

    public static String resource(String path) throws IOException {
        try (InputStream in = Assets.class.getResourceAsStream(path)) {
            if (in == null) throw new FileNotFoundException(path);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /** SEED id -> {lat, lon}. */
    public static Map<String, double[]> stationCoordinates() throws IOException {
        Map<String, double[]> m = new HashMap<>();
        List<String> l = lines("stations.csv");
        List<String> h = List.of(l.get(0).trim().split(","));
        for (String s : l.subList(1, l.size())) {
            String[] f = s.trim().split(",");
            m.put(f[h.indexOf("seed_id")], new double[]{
                Double.parseDouble(f[h.indexOf("lat")]), Double.parseDouble(f[h.indexOf("lon")])});
        }
        return m;
    }
}
