package edu.hpdp.pulse.io;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Small static course files, packaged in the jar so every run names exactly what it used. */
public final class Assets {
    private Assets() {}

    public static List<String> lines(String name) throws IOException {
        try (InputStream in = Assets.class.getResourceAsStream("/assets/" + name)) {
            if (in == null) throw new FileNotFoundException("asset " + name);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
        }
    }
}
