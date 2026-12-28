package edu.hpdp.pulse;

import edu.hpdp.pulse.io.*;
import edu.hpdp.pulse.uc1.*;
import edu.hpdp.pulse.uc2.*;
import java.time.Instant;
import org.apache.flink.streaming.api.datastream.*;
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
        // Chunks are written at their end time, so a range is read a little past its end and cut by chunk start.
        Long readUntil = end == null || end == Long.MAX_VALUE ? end : Long.valueOf(end + 10_000);
        long from = start == null ? Long.MIN_VALUE : start, to = end == null ? Long.MAX_VALUE : end;
        String dir = p.get("out", "hdfs://namenode:8020/seismic") + (bounded ? "/bounded" : "/live");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(p.getLong("checkpoint-ms", 10_000));

        SingleOutputStreamOperator<TriggerRow> triggers = env
            .fromSource(WaveSource.source(p.get("brokers", "kafka:19092"), p.get("topic", "seis.waveform.chunks"),
                "pulse-" + runId, start, readUntil), WaveSource.watermarks(), "waveforms").uid("waveforms")
            .filter(m -> m.seedId != null && m.startMs >= from && m.startMs < to).name("chunks in range").uid("chunks-in-range")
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

        SingleOutputStreamOperator<CandidateRow> found = triggers.filter(t -> t.kind.equals("TRIGGER_ON")).name("ON only").uid("on-only")
            .keyBy(t -> 0).process(new AssociateFunction(cfg.latenessMs())).setParallelism(1).name("UC2 association").uid("uc2-associate");

        DataStream<CatalogMsg> catalog = env.fromSource(CatalogSource.source(p.get("brokers", "kafka:19092"),
                p.get("catalog-topic", "seis.catalog.feed"), "pulse-" + runId, bounded),
            CatalogSource.watermarks(), "catalog").setParallelism(1).uid("catalog");

        SingleOutputStreamOperator<CandidateRow> matched = found.filter(c -> c.state.equals("PENDING_VALIDATION")).setParallelism(1).uid("pending-only")
            .keyBy(c -> 0).connect(catalog.filter(m -> m.type.equals("publication")).setParallelism(1).uid("publications").keyBy(m -> 0))
            .process(new MatchFunction()).setParallelism(1).name("UC2 matching").uid("uc2-match");

        found.union(matched).sinkTo(HdfsTable.<CandidateRow>sink(dir, "candidates_avro", runId, bounded, (c, r) -> {
            r.put("run_id", runId); r.put("candidate_id", c.candidateId); r.put("state", c.state);
            r.put("first_trigger_event_ms", c.firstTriggerMs); r.put("stations", c.stations);
            r.put("catalog_event_id", c.catalogEventId); r.put("catalog_version", c.catalogVersion);
            r.put("state_event_ms", c.stateEventMs); r.put("emitted_wall_ms", c.emittedWallMs);
        }, c -> "rule_version=" + rule + "/" + HdfsTable.dt(c.firstTriggerMs))).setParallelism(1).name("candidates → HDFS").uid("sink-candidates");

        env.execute("pulse-" + runId);
    }
}
