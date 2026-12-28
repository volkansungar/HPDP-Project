package edu.hpdp.pulse.io;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.BulkWriter;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.formats.parquet.ParquetWriterFactory;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.PartFileInfo;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.CheckpointRollingPolicy;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;

/** Writes rows to a partitioned HDFS table: Avro in the live run, Parquet in the bounded run. */
public final class HdfsTable {
    private HdfsTable() {}

    public interface Fill<T> extends Serializable { void fill(T row, GenericRecord out); }
    public interface Partition<T> extends Serializable { String of(T row); }

    public static String dt(long eventMs) { return "dt=" + Instant.ofEpochMilli(eventMs).toString().substring(0, 10); }

    public static String schema(String table) {
        // avro_ext holds our extended versions of contract schemas (extra, defaulted columns only)
        InputStream ext = HdfsTable.class.getResourceAsStream("/avro_ext/" + table + ".avsc");
        try (InputStream in = ext != null ? ext : HdfsTable.class.getResourceAsStream("/avro/" + table + ".avsc")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) { throw new IllegalStateException(e); }
    }

    /** Parquet adds a TIMESTAMP column x_ts beside every x_ms column. */
    static Schema withTimestamps(Schema s) {
        List<Schema.Field> fs = new ArrayList<>();
        for (Schema.Field f : s.getFields()) {
            fs.add(new Schema.Field(f, f.schema()));
            if (!f.name().equals("event_ms") && !f.name().endsWith("_event_ms") && !f.name().endsWith("_wall_ms")) continue;
            Schema ts = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
            boolean nullable = f.schema().getType() == Schema.Type.UNION;
            fs.add(new Schema.Field(f.name().replaceAll("_ms$", "_ts"),
                nullable ? Schema.createUnion(Schema.create(Schema.Type.NULL), ts) : ts, null, (Object) null));
        }
        return Schema.createRecord(s.getName(), s.getDoc(), s.getNamespace(), false, fs);
    }

    static <T> GenericRecord record(Schema s, Fill<T> fill, T row) {
        GenericRecord r = new GenericData.Record(s);
        fill.fill(row, r);
        for (Schema.Field f : s.getFields())
            if (f.name().endsWith("_ts") && r.get(f.pos()) == null) r.put(f.pos(), r.get(f.name().replaceAll("_ts$", "_ms")));
        return r;
    }

    public static <T> FileSink<T> sink(String dir, String table, String runId, boolean parquet,
                                       Fill<T> fill, Partition<T> partition) {
        String json = schema(table);
        BulkWriter.Factory<T> f = parquet ? parquet(json, fill) : avro(json, fill);
        return FileSink.forBulkFormat(new Path(dir + "/" + table), f)
            .withRollingPolicy(parquet ? new CloseIdle<T>() : OnCheckpointRollingPolicy.<T, String>build())
            .withBucketCheckInterval(1000)
            .withBucketAssigner(new BucketAssigner<T, String>() {
                @Override public String getBucketId(T row, Context c) { return partition.of(row); }
                @Override public SimpleVersionedSerializer<String> getSerializer() { return SimpleVersionedStringSerializer.INSTANCE; }
            })
            .withOutputFileConfig(new OutputFileConfig(runId, parquet ? ".parquet" : ".avro"))
            .build();
    }

    /**
     * A bounded run crosses hundreds of dt partitions between two checkpoints, and every open Parquet writer holds
     * buffers for all its columns. Files nobody wrote to for 2 s are closed early; exactly-once is unaffected.
     */
    private static final class CloseIdle<T> extends CheckpointRollingPolicy<T, String> {
        @Override public boolean shouldRollOnEvent(PartFileInfo<String> f, T row) { return false; }
        @Override public boolean shouldRollOnProcessingTime(PartFileInfo<String> f, long now) {
            return now - f.getLastUpdateTime() > 2000;
        }
    }

    private static <T> BulkWriter.Factory<T> avro(String json, Fill<T> fill) {
        return out -> new AvroWriter<>(json, fill, out);
    }

    private static final class AvroWriter<T> implements BulkWriter<T> {
        private final Schema schema;
        private final Fill<T> fill;
        private final DataFileWriter<GenericRecord> w;

        AvroWriter(String json, Fill<T> fill, FSDataOutputStream out) throws IOException {
            this.schema = new Schema.Parser().parse(json);
            this.fill = fill;
            this.w = new DataFileWriter<>(new GenericDatumWriter<>(schema));
            w.setCodec(CodecFactory.deflateCodec(6));
            w.create(schema, out);
        }
        @Override public void addElement(T row) throws IOException { w.append(record(schema, fill, row)); }
        @Override public void flush() throws IOException { w.flush(); }
        @Override public void finish() throws IOException { w.flush(); }   // the sink closes the stream
    }

    private static <T> BulkWriter.Factory<T> parquet(String json, Fill<T> fill) {
        BulkWriter.Factory<GenericRecord> inner = new ParquetWriterFactory<>(out ->
            AvroParquetWriter.<GenericRecord>builder(out).withSchema(withTimestamps(new Schema.Parser().parse(json)))
                .withDataModel(GenericData.get()).withCompressionCodec(CompressionCodecName.GZIP).build());
        return out -> {
            Schema s = withTimestamps(new Schema.Parser().parse(json));
            BulkWriter<GenericRecord> w = inner.create(out);
            return new BulkWriter<T>() {
                @Override public void addElement(T row) throws IOException { w.addElement(record(s, fill, row)); }
                @Override public void flush() throws IOException { w.flush(); }
                @Override public void finish() throws IOException { w.finish(); }
            };
        };
    }
}
