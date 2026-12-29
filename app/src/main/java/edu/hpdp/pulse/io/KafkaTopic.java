package edu.hpdp.pulse.io;

import java.nio.charset.StandardCharsets;
import org.apache.avro.Schema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Optional derived topics (--publish true): the same rows as the HDFS tables, as JSON, the moment they are produced.
 * Delivery is at least once: after a failure a row can appear twice, with the same key. The exactly-once record is HDFS.
 */
public final class KafkaTopic {
    private KafkaTopic() {}

    public static <T> KafkaSink<T> sink(String brokers, String topic, String table, HdfsTable.Fill<T> fill) {
        String json = HdfsTable.schema(table);
        return KafkaSink.<T>builder().setBootstrapServers(brokers).setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setProperty("linger.ms", "5")
            .setRecordSerializer(new Rows<>(topic, json, fill)).build();
    }

    private static final class Rows<T> implements KafkaRecordSerializationSchema<T> {
        private final String topic, json;
        private final HdfsTable.Fill<T> fill;
        private transient Schema schema;

        Rows(String topic, String json, HdfsTable.Fill<T> fill) { this.topic = topic; this.json = json; this.fill = fill; }

        @Override public ProducerRecord<byte[], byte[]> serialize(T row, KafkaSinkContext c, Long ts) {
            if (schema == null) schema = new Schema.Parser().parse(json);
            var r = HdfsTable.record(schema, fill, row);
            String key = r.get(1).toString();   // the first column after run_id is the row's id
            return new ProducerRecord<>(topic, key.getBytes(StandardCharsets.UTF_8), r.toString().getBytes(StandardCharsets.UTF_8));
        }
    }
}
