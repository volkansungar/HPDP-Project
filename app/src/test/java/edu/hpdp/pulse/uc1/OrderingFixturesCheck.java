package edu.hpdp.pulse.uc1;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.regex.*;

/** Replays a fixture through ChannelDetector and prints a canonical line per case (compared by tools/check_uc1.py). */
public final class OrderingFixturesCheck {
    static final double SENS = 627369000.0;

    public static void main(String[] a) throws Exception {
        for (String name : List.of("in_order", "reversed", "duplicated", "jittered_5s", "gapped_6s"))
            for (long l : new long[]{1000, 5000}) {
                for (boolean restart : new boolean[]{false, true})
                    run(Path.of(a[0], "ordering_" + name + ".jsonl"), name, l, restart);
            }
    }

    static void run(Path p, String name, long lateness, boolean restart) throws Exception {
        ChannelDetector d = new ChannelDetector(new Uc1Config("v1", 4.0, 1.5, lateness, 1000, 600_000), SENS);
        List<ChannelDetector.Trigger> out = new ArrayList<>();
        long wm = -1;
        int n = 0;
        for (String line : Files.readAllLines(p)) {
            if (line.contains("\"heartbeat\"")) {
                wm = Math.max(wm, num(line, "event_ms"));
            } else {
                String s = line.substring(line.indexOf("\"samples\": [") + 12, line.indexOf(']'));
                int[] x = Arrays.stream(s.split(",")).mapToInt(v -> Integer.parseInt(v.trim())).toArray();
                var c = new ChannelDetector.Chunk(num(line, "start_event_ms"), 100.0, x);
                var o = d.offer(c);
                if (o == ChannelDetector.Offer.DUPLICATE) continue;
                if (o == ChannelDetector.Offer.ACCEPTED) wm = Math.max(wm, c.endMs());
            }
            out.addAll(d.advance(wm));
            // crash/restore after every 50th record: serialized state must continue identically
            if (restart && ++n % 50 == 0) d = copy(d);
        }
        out.addAll(d.advance(Long.MAX_VALUE));
        StringJoiner t = new StringJoiner(",");
        for (var x : out) t.add(x.kind() + "@" + x.timeMs());
        System.out.println(String.join("|", name, "L=" + lateness / 1000 + "s", restart ? "restart" : "plain", t.toString(),
            "" + d.duplicates, "" + d.tooLate, "" + d.resets));
    }

    static long num(String line, String f) {
        Matcher m = Pattern.compile("\"" + f + "\": (\\d+)").matcher(line);
        if (!m.find()) throw new IllegalArgumentException(f);
        return Long.parseLong(m.group(1));
    }

    static ChannelDetector copy(ChannelDetector d) throws Exception {
        var b = new ByteArrayOutputStream();
        try (var o = new ObjectOutputStream(b)) { o.writeObject(d); }
        return (ChannelDetector) new ObjectInputStream(new ByteArrayInputStream(b.toByteArray())).readObject();
    }
}
