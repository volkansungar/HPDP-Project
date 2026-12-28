package edu.hpdp.pulse.io;

import com.fasterxml.jackson.core.*;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Kafka source, JSON decoding and per-partition watermarks for the waveform topic. */
public final class WaveSource {
    /**
     * Partitions hold different numbers of stations, so on a backlog some would run days ahead and everything
     * waiting for the common watermark would pile up in state. All partitions stay within MAX_DRIFT of the slowest.
     */
    static final String ALIGN = "waveforms";
    static final Duration MAX_DRIFT = Duration.ofHours(2), ALIGN_EVERY = Duration.ofMillis(200);

    private WaveSource() {}

    /** start/end are event times (the Kafka timestamps); end == null means never stop. */
    public static KafkaSource<WaveMsg> source(String brokers, String topic, String group, Long start, Long end) {
        KafkaSourceBuilder<WaveMsg> b = KafkaSource.<WaveMsg>builder()
            .setBootstrapServers(brokers).setTopics(topic).setGroupId(group)
            .setStartingOffsets(start == null ? OffsetsInitializer.earliest() : OffsetsInitializer.timestamp(start))
            .setProperty("partition.discovery.interval.ms", "-1")
            .setDeserializer(new Decoder());
        if (end != null) b.setBounded(end == Long.MAX_VALUE ? OffsetsInitializer.latest() : OffsetsInitializer.timestamp(end));
        return b.build();
    }

    /** Heartbeats move every partition's watermark, so quiet partitions never hold timers back. */
    public static WatermarkStrategy<WaveMsg> watermarks() {
        return WatermarkStrategy.<WaveMsg>forGenerator(c -> new WatermarkGenerator<>() {
                private long max = Long.MIN_VALUE;
                @Override public void onEvent(WaveMsg m, long ts, WatermarkOutput out) {
                    if (m.clockMs > max) { max = m.clockMs; out.emitWatermark(new Watermark(max)); }
                }
                @Override public void onPeriodicEmit(WatermarkOutput out) {}
            })
            .withTimestampAssigner((m, ts) -> m.startMs)
            .withIdleness(Duration.ofSeconds(60))
            .withWatermarkAlignment(ALIGN, MAX_DRIFT, ALIGN_EVERY);
    }

    static final class Decoder implements KafkaRecordDeserializationSchema<WaveMsg> {
        private static final JsonFactory JSON = new JsonFactory();
        private transient Map<Integer, Long> clocks;

        @Override public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<WaveMsg> out) throws IOException {
            if (clocks == null) clocks = new HashMap<>();
            WaveMsg m = parse(r.value());
            long t = m.seedId == null ? m.startMs : m.endMs();
            m.clockMs = clocks.merge(r.partition(), t, Math::max);
            m.arrivalWallMs = System.currentTimeMillis();
            out.collect(m);
        }

        static WaveMsg parse(byte[] v) throws IOException {
            WaveMsg m = new WaveMsg();
            try (JsonParser p = JSON.createParser(v)) {
                p.nextToken();
                while (p.nextToken() == JsonToken.FIELD_NAME) {
                    String f = p.currentName();
                    p.nextToken();
                    switch (f) {
                        case "seed_id" -> m.seedId = p.getText();
                        case "start_event_ms", "event_ms" -> m.startMs = p.getLongValue();
                        case "sampling_rate" -> m.samplingRate = p.getDoubleValue();
                        case "samples" -> {
                            int[] x = new int[200];
                            int n = 0;
                            while (p.nextToken() != JsonToken.END_ARRAY) {
                                if (n == x.length) x = Arrays.copyOf(x, n * 2);
                                x[n++] = p.getIntValue();
                            }
                            m.samples = n == x.length ? x : Arrays.copyOf(x, n);
                        }
                        default -> p.skipChildren();
                    }
                }
            }
            return m;
        }

        @Override public TypeInformation<WaveMsg> getProducedType() { return TypeInformation.of(WaveMsg.class); }
    }
}
