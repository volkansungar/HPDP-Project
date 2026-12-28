package edu.hpdp.pulse.io;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public final class CatalogSource {
    private CatalogSource() {}

    public static KafkaSource<CatalogMsg> source(String brokers, String topic, String group, boolean bounded) {
        KafkaSourceBuilder<CatalogMsg> b = KafkaSource.<CatalogMsg>builder()
            .setBootstrapServers(brokers).setTopics(topic).setGroupId(group)
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setProperty("partition.discovery.interval.ms", "-1")
            .setDeserializer(new Decoder());
        if (bounded) b.setBounded(OffsetsInitializer.latest());
        return b.build();
    }

    /**
     * The topic is ordered by available_at, so event time t means everything before t was read.
     * aligned: stay within a day of the waveforms. A live run needs this on a backlog: the catalog would otherwise
     * race through seven months of dt partitions and open hundreds of HDFS files between two checkpoints.
     */
    public static WatermarkStrategy<CatalogMsg> watermarks(boolean aligned) {
        WatermarkStrategy<CatalogMsg> w = WatermarkStrategy.<CatalogMsg>forGenerator(c -> new WatermarkGenerator<>() {
                private long max = Long.MIN_VALUE;
                @Override public void onEvent(CatalogMsg m, long ts, WatermarkOutput out) {
                    if (m.timeMs > max) { max = m.timeMs; out.emitWatermark(new Watermark(max - 1)); }
                }
                @Override public void onPeriodicEmit(WatermarkOutput out) {}
            })
            .withTimestampAssigner((m, ts) -> m.timeMs)
            .withIdleness(Duration.ofSeconds(60));
        return aligned ? w.withWatermarkAlignment(WaveSource.ALIGN, Duration.ofDays(1), WaveSource.ALIGN_EVERY) : w;
    }

    static final class Decoder implements KafkaRecordDeserializationSchema<CatalogMsg> {
        private static final ObjectMapper JSON = new ObjectMapper();

        @Override public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<CatalogMsg> out) throws IOException {
            JsonNode n = JSON.readTree(r.value());
            CatalogMsg m = new CatalogMsg();
            m.type = n.get("type").asText();
            switch (m.type) {
                case "heartbeat" -> m.timeMs = n.get("event_ms").asLong();
                case "slot_tick" -> m.timeMs = n.get("slot_ms").asLong();
                case "publication" -> {
                    m.timeMs = n.get("available_at_ms").asLong();
                    m.eventId = n.get("event_id").asText();
                    m.version = n.get("version").asInt();
                    m.originMs = n.get("origin_ms").asLong();
                    m.lat = n.get("lat").asDouble(); m.lon = n.get("lon").asDouble();
                    m.depthKm = n.get("depth_km").asDouble(); m.magnitude = n.get("magnitude").asDouble();
                }
                default -> throw new IOException("unknown catalog record type " + m.type);
            }
            out.collect(m);
        }

        @Override public TypeInformation<CatalogMsg> getProducedType() { return TypeInformation.of(CatalogMsg.class); }
    }
}
