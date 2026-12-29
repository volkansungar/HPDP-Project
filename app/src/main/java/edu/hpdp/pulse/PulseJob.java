package edu.hpdp.pulse;

import com.fasterxml.jackson.databind.*;
import edu.hpdp.pulse.io.*;
import edu.hpdp.pulse.uc1.*;
import edu.hpdp.pulse.uc2.*;
import edu.hpdp.pulse.uc3.*;
import edu.hpdp.pulse.uc4.*;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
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
        // Thresholds come from rules/rules_VERSION.json; --on, --off and --lateness-ms override them for experiments.
        JsonNode rules = new ObjectMapper().readTree(Assets.resource("/rules/rules_" + rule + ".json"));
        JsonNode det = rules.get("detector");
        Uc1Config cfg = new Uc1Config(rule, p.getDouble("on", det.get("on_threshold").asDouble()), p.getDouble("off", det.get("off_threshold").asDouble()),
            p.getLong("lateness-ms", rules.get("reorder").get("lateness_ms").asLong()), det.get("max_gap_ms").asLong(), det.get("dedup_horizon_ms").asLong());
        Long start = p.has("start") ? Instant.parse(p.get("start")).toEpochMilli() : null;
        Long end = !bounded ? null : p.has("end") ? Instant.parse(p.get("end")).toEpochMilli() : Long.MAX_VALUE;
        // Chunks are written at their end time, so a range is read a little past its end and cut by chunk start.
        Long readUntil = end == null || end == Long.MAX_VALUE ? end : Long.valueOf(end + 10_000);
        long from = start == null ? Long.MIN_VALUE : start, to = end == null ? Long.MAX_VALUE : end;
        String dir = p.get("out", "hdfs://namenode:8020/seismic") + (bounded ? "/bounded" : "/live");

        List<String> ucs = List.of(p.get("uc", "1,2").split(","));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(p.getLong("checkpoint-ms", 10_000));

        env.setBufferTimeout(p.getLong("buffer-timeout-ms", 10));
        DataStream<CatalogMsg> catalog = env.fromSource(CatalogSource.source(p.get("brokers", "kafka:19092"),
                p.get("catalog-topic", "seis.catalog.feed"), "pulse-" + runId, bounded),
            CatalogSource.watermarks(!bounded), "catalog").setParallelism(1).uid("catalog");

        if (ucs.contains("1")) detect(p, env, catalog, cfg, rules.get("association"), runId, dir, bounded, start, readUntil, from, to);
        if (ucs.contains("3")) forecast(p, catalog, runId, dir, bounded);
        env.execute("pulse-" + runId);
    }

    /** UC1 and UC2: chunks to triggers, station health, candidates and catalog matches. */
    private static void detect(ParameterTool p, StreamExecutionEnvironment env, DataStream<CatalogMsg> catalog, Uc1Config cfg, JsonNode assoc,
                               String runId, String dir, boolean bounded, Long start, Long readUntil, long from, long to) {
        String rule = cfg.ruleVersion();
        SingleOutputStreamOperator<TriggerRow> triggers = env
            .fromSource(WaveSource.source(p.get("brokers", "kafka:19092"), p.get("topic", "seis.waveform.chunks"),
                "pulse-" + runId, start, readUntil), WaveSource.watermarks(), "waveforms").uid("waveforms")
            .filter(m -> m.seedId != null && m.startMs >= from && m.startMs < to).name("chunks in range").uid("chunks-in-range")
            .keyBy(m -> m.seedId)
            .process(new Uc1Function(cfg)).name("UC1 triggers").uid("uc1");

        HdfsTable.Fill<TriggerRow> triggerRow = (t, r) -> {
            r.put("run_id", runId); r.put("trigger_id", t.triggerId); r.put("seed_id", t.seedId); r.put("kind", t.kind);
            r.put("trigger_event_ms", t.eventMs); r.put("peak_ratio", t.peakRatio); r.put("emitted_wall_ms", t.emittedWallMs);
        };
        publish(p, triggers, "triggers", triggerRow);
        triggers.sinkTo(HdfsTable.sink(dir, "triggers_avro", runId, bounded, triggerRow, t -> "rule_version=" + rule + "/" + HdfsTable.dt(t.eventMs))).setParallelism(1).name("triggers → HDFS").uid("sink-triggers");

        triggers.getSideOutput(Uc1Function.HEALTH).sinkTo(HdfsTable.<HealthRow>sink(dir, "station_health_avro", runId, bounded, (h, r) -> {
            r.put("run_id", runId); r.put("seed_id", h.seedId); r.put("minute_event_ms", h.minuteMs); r.put("chunks", h.chunks);
            r.put("duplicates", h.duplicates); r.put("chunks_too_late", h.tooLate); r.put("gap_seconds", h.gapSeconds);
            r.put("mean_delay_ms", h.meanDelayMs);
        }, h -> HdfsTable.dt(h.minuteMs))).setParallelism(1).name("health → HDFS").uid("sink-health");

        SingleOutputStreamOperator<CandidateRow> found = triggers.filter(t -> t.kind.equals("TRIGGER_ON")).name("ON only").uid("on-only")
            .keyBy(t -> 0).process(new AssociateFunction(cfg.latenessMs(), assoc.get("window_ms").asLong(), assoc.get("radius_km").asDouble())).setParallelism(1).name("UC2 association").uid("uc2-associate");

        SingleOutputStreamOperator<CandidateRow> matched = found.filter(c -> c.state.equals("PENDING_VALIDATION")).setParallelism(1).uid("pending-only")
            .keyBy(c -> 0).connect(catalog.filter(m -> m.type.equals("publication")).setParallelism(1).uid("publications").keyBy(m -> 0))
            .process(new MatchFunction()).setParallelism(1).name("UC2 matching").uid("uc2-match");

        if (List.of(p.get("uc", "1,2").split(",")).contains("4")) estimate(p, triggers, found, runId, dir, bounded, rule);

        HdfsTable.Fill<CandidateRow> candidateRow = (c, r) -> {
            r.put("run_id", runId); r.put("candidate_id", c.candidateId); r.put("state", c.state);
            r.put("first_trigger_event_ms", c.firstTriggerMs); r.put("stations", c.stations);
            r.put("catalog_event_id", c.catalogEventId); r.put("catalog_version", c.catalogVersion);
            r.put("state_event_ms", c.stateEventMs); r.put("emitted_wall_ms", c.emittedWallMs);
        };
        publish(p, found.union(matched), "candidates", candidateRow);
        found.union(matched).sinkTo(HdfsTable.sink(dir, "candidates_avro", runId, bounded, candidateRow, c -> "rule_version=" + rule + "/" + HdfsTable.dt(c.firstTriggerMs))).setParallelism(1).name("candidates → HDFS").uid("sink-candidates");
    }

    /** UC4: features of every PRELIMINARY candidate, magnitude estimate and alert. */
    private static void estimate(ParameterTool p, SingleOutputStreamOperator<TriggerRow> triggers, DataStream<CandidateRow> found,
                                 String runId, String dir, boolean bounded, String rule) {
        DataStream<EewRow> rows = found.filter(c -> c.state.equals("PRELIMINARY")).setParallelism(1).uid("preliminary-only")
            .keyBy(c -> 0).connect(triggers.getSideOutput(Uc1Function.WINDOWS).keyBy(w -> 0))
            .process(new EewFeatureFunction()).setParallelism(1).name("UC4 features").uid("uc4-features");
        rows.sinkTo(HdfsTable.<EewRow>sink(dir, "eew_features", runId, bounded, (e, r) -> {
            r.put("run_id", runId); r.put("candidate_id", e.candidateId); r.put("event_ms", e.eventMs); r.put("stations", e.stations);
            r.put("trigger_times_ms", e.triggerTimes); r.put("features", e.features);
        }, partition(p, "rule_version=" + rule, (EewRow e) -> e.eventMs))).setParallelism(1).name("UC4 features → HDFS").uid("sink-eew-features");
        if (p.has("eew-models"))
            predictions(p, rows.flatMap(new EewModelFunction(List.of(p.get("eew-models").split(",")))).setParallelism(1)
                .name("UC4 magnitude and alert").uid("uc4-model"), runId, dir, bounded, "uc4");
    }

    /** UC3: latest version per event, profile per cell and slot, forecasts, and labels 14 days later. */
    private static void forecast(ParameterTool p, DataStream<CatalogMsg> catalog, String runId, String dir, boolean bounded) {
        String version = p.get("feature-version", "v1");
        DataStream<CellMsg> ticks = catalog.filter(m -> m.type.equals("slot_tick")).setParallelism(1).uid("ticks")
            .flatMap(new TickFunction()).setParallelism(1).uid("ticks-per-cell");
        DataStream<CatalogMsg> publications = catalog.filter(m -> m.type.equals("publication")).setParallelism(1).uid("uc3-publications");
        publications.sinkTo(HdfsTable.<CatalogMsg>sink(dir, "catalog_publications", runId, bounded, (m, r) -> {
            r.put("run_id", runId); r.put("event_id", m.eventId); r.put("version", m.version); r.put("available_event_ms", m.timeMs);
            r.put("origin_event_ms", m.originMs); r.put("lat", m.lat); r.put("lon", m.lon); r.put("depth_km", m.depthKm);
            r.put("magnitude", m.magnitude);
        }, partition(p, "rule_version=" + version, (CatalogMsg m) -> m.timeMs))).setParallelism(1).name("publications → HDFS").uid("sink-publications");
        SingleOutputStreamOperator<Profile> profiles = publications
            .keyBy(m -> m.eventId).process(new LatestVersionFunction()).name("UC3 latest version").uid("uc3-latest")
            .union(ticks).keyBy(m -> m.cell)
            .process(new ProfileFunction(p.getBoolean("seed-last-m3", true))).name("UC3 profiles").uid("uc3-profiles");

        profiles.sinkTo(HdfsTable.<Profile>sink(dir, "region_profiles_pq", runId, bounded, (f, r) -> {
            r.put("run_id", runId); r.put("region_cell", f.cell); r.put("slot_start", f.slotMs);
            r.put("n_1d", f.n1d); r.put("n_7d", f.n7d); r.put("n_30d", f.n30d); r.put("n_m3_30d", f.nM3_30d);
            r.put("max_mag_7d", f.maxMag7d); r.put("hours_since_m3", f.hoursSinceM3); r.put("rate_ratio_7d", f.rateRatio7d);
            r.put("fault_km", f.faultKm);
        }, partition(p, "rule_version=" + version, (Profile f) -> f.slotMs))).setParallelism(1).name("profiles → HDFS").uid("sink-profiles");

        profiles.getSideOutput(ProfileFunction.LABELS).sinkTo(HdfsTable.<LabelRow>sink(dir, "forecast_labels", runId, bounded, (l, r) -> {
            r.put("run_id", runId); r.put("region_cell", l.cell); r.put("slot_event_ms", l.slotMs);
            r.put("label_cutoff_event_ms", l.cutoffMs); r.put("label", l.label);
        }, partition(p, "rule_version=" + version, (LabelRow l) -> l.slotMs))).setParallelism(1).name("labels → HDFS").uid("sink-labels");

        if (!p.has("forecast-models")) return;
        predictions(p, profiles.flatMap(new ForecastFunction(List.of(p.get("forecast-models").split(",")),
            time(p, "predict-from", Long.MIN_VALUE), time(p, "warmup-until", Long.MIN_VALUE))).name("UC3 forecast").uid("uc3-forecast"),
            runId, dir, bounded, "uc3");
    }

    private static void predictions(ParameterTool p, DataStream<PredictionRow> rows, String runId, String dir, boolean bounded, String id) {
        HdfsTable.Partition<PredictionRow> dt = partition(p, "", x -> x.eventMs);
        HdfsTable.Fill<PredictionRow> predictionRow = (x, r) -> {
            r.put("run_id", runId); r.put("entity_id", x.entityId); r.put("features", x.features); r.put("prediction", x.prediction);
            r.put("baseline", x.baseline); r.put("alerted", x.alerted); r.put("is_warmup", x.isWarmup); r.put("event_ms", x.eventMs);
            r.put("third_chunk_arrival_wall_ms", x.thirdChunkArrivalWallMs); r.put("ready_wall_ms", x.readyWallMs);
            r.put("emitted_wall_ms", x.emittedWallMs); r.put("prediction_sigma", x.sigma);
        };
        publish(p, rows, "predictions", predictionRow);
        rows.sinkTo(HdfsTable.sink(dir, "predictions_avro", runId, bounded, predictionRow, x -> "model_name=" + x.modelName + "/model_version=" + x.modelVersion + dt.of(x)))
            .setParallelism(1).name("predictions → HDFS").uid("sink-predictions-" + id);
    }

    /** --publish true also sends the rows to seis.triggers, seis.candidates and seis.predictions. */
    private static <T> void publish(ParameterTool p, DataStream<T> rows, String name, HdfsTable.Fill<T> fill) {
        if (p.getBoolean("publish", false))
            rows.sinkTo(KafkaTopic.sink(p.get("brokers", "kafka:19092"), "seis." + name, name + "_avro", fill)).setParallelism(1).name(name + " → Kafka");
    }

    private interface Time<T> extends java.io.Serializable { long of(T row); }

    /** dt per day; the 20-year history run uses --dt-by month (dt = first of the month) to avoid 7,000 tiny files. */
    private static <T> HdfsTable.Partition<T> partition(ParameterTool p, String prefix, Time<T> time) {
        boolean month = p.get("dt-by", "day").equals("month");
        return row -> {
            String dt = HdfsTable.dt(time.of(row));
            return prefix + "/" + (month ? dt.substring(0, dt.length() - 2) + "01" : dt);
        };
    }

    private static long time(ParameterTool p, String name, long dflt) {
        return p.has(name) ? Instant.parse(p.get(name)).toEpochMilli() : dflt;
    }

    static final class TickFunction extends RichFlatMapFunction<CatalogMsg, CellMsg> {
        private transient List<String> cells;
        @Override public void open(OpenContext c) throws Exception { cells = List.copyOf(Cells.load().keySet()); }
        @Override public void flatMap(CatalogMsg m, Collector<CellMsg> out) {
            for (String c : cells) out.collect(new CellMsg(CellMsg.TICK, c, m.timeMs));
        }
    }
}
