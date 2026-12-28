package edu.hpdp.pulse;

import edu.hpdp.pulse.io.*;
import edu.hpdp.pulse.uc1.*;
import java.time.Instant;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;

/**
 * The one pipeline. --mode live never stops and writes Avro; --mode bounded reads the same
 * topic from --start to --end with the same operators (STREAMING semantics) and writes Parquet.
 */
public final class PulseJob {
    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        boolean bounded = switch (p.getRequired("mode")) {
            case "live" -> false;
            case "bounded" -> true;
            default -> throw new IllegalArgumentException("--mode live | bounded");
        };
        String runId = p.getRequired("run-id");
        String rule = p.get("rule-version", "v1");
        Uc1Config cfg = new Uc1Config(rule, p.getDouble("on", 4.0), p.getDouble("off", 1.5),
            p.getLong("lateness-ms", 1000), 1000, 600_000);
        Long start = p.has("start") ? Instant.parse(p.get("start")).toEpochMilli() : null;
        Long end = !bounded ? null : p.has("end") ? Instant.parse(p.get("end")).toEpochMilli() : Long.MAX_VALUE;
        String dir = p.get("out", "hdfs://namenode:8020/seismic") + (bounded ? "/bounded" : "/live");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(p.getLong("checkpoint-ms", 10_000));

        SingleOutputStreamOperator<TriggerRow> triggers = env
            .fromSource(WaveSource.source(p.get("brokers", "kafka:19092"), p.get("topic", "seis.waveform.chunks"),
                "pulse-" + runId, start, end), WaveSource.watermarks(), "waveforms").uid("waveforms")
            .filter(m -> m.seedId != null).name("drop heartbeats").uid("drop-heartbeats")
            .keyBy(m -> m.seedId)
            .process(new Uc1Function(cfg)).name("UC1 triggers").uid("uc1");

        triggers.sinkTo(HdfsTable.<TriggerRow>sink(dir, "triggers_avro", runId, bounded, (t, r) -> {
            r.put("run_id", runId); r.put("trigger_id", t.triggerId); r.put("seed_id", t.seedId); r.put("kind", t.kind);
            r.put("trigger_event_ms", t.eventMs); r.put("peak_ratio", t.peakRatio); r.put("emitted_wall_ms", t.emittedWallMs);
        }, t -> "rule_version=" + rule + "/" + HdfsTable.dt(t.eventMs))).setParallelism(1).name("triggers → HDFS").uid("sink-triggers");

        triggers.getSideOutput(Uc1Function.HEALTH).sinkTo(HdfsTable.<HealthRow>sink(dir, "station_health_avro", runId, bounded, (h, r) -> {
            r.put("run_id", runId); r.put("seed_id", h.seedId); r.put("minute_event_ms", h.minuteMs); r.put("chunks", h.chunks);
            r.put("duplicates", h.duplicates); r.put("chunks_too_late", h.tooLate); r.put("gap_seconds", h.gapSeconds);
            r.put("mean_delay_ms", h.meanDelayMs);
        }, h -> HdfsTable.dt(h.minuteMs))).setParallelism(1).name("health → HDFS").uid("sink-health");

        env.execute("pulse-" + runId);
    }
}
