Seismic Pulse — Term Project (v4) 

# Seismic Pulse — Term Project 

**A Kappa pipeline for earthquake detection, forecasting and early magnitude estimation on real seismic data** 

High Performance Data Processing · Term project · Oct 27, 2026 

## 0. At a glance 

You will build a distributed pipeline for two weeks of real seismometer recordings from the **2019 Ridgecrest earthquake sequence** in California (an M6.4 and an M7.1, followed by thousands of aftershocks), replayed through Kafka as if they were arriving live. The pipeline does two things and checks both against the official earthquake catalog: 

- **Warns:** it detects earthquakes, estimates their magnitude from the first 3 seconds of signal and raises an alert. 

**Forecasts:** it keeps an activity profile for every region and, every 6 hours, gives the probability of an M ≥ 3 earthquake there within the next 7 days. 

The architecture is **Kappa** : one replayable event log (Kafka) and one code base, run in two ways. The **live run** reads the topics as a never-ending stream; the **bounded run** reads a closed time range of the same topics to rebuild history, train models and reprocess with improved rules. 

|Part|What you build|Points|
|---|---|---|
|UC1|Waveforms → station triggers|15|
|UC2|Triggers → candidates, matched to the catalog|15|
|UC3|Region profiles → 7-day earthquake forecasts|15|
|UC4|First 3 s of signal → magnitude and alert|10|
|Kappa|Same code live and bounded; reprocessing|15|
|Robustness|Fault tolerance, late data, performance|20|
|Report and demo|Results, honest limits, live demo|10|



No seismology background is needed (Section 1 covers it), and the signal-processing functions are provided in Python and Java: your work is the data system around them. 

Page 1 of 15 

Seismic Pulse — Term Project (v4) 

### What is fixed and what is yours 

A few things are fixed so that every group is measured with the same ruler; the rest is your engineering decision. 

|Fixed for every group|Your decision|
|---|---|
|Data, time windows, the replay set|Processing windows and buffering|
|Source topics: 2 s chunks, keys,<br>timestamps|Derived topics, their partitioning and<br>schemas|
|Output contract (Section 7)|Extra tables and columns|
|Course scorer and official metrics|State, timers and recovery design|
|Reference methods, as your baseline|Better matching, features or models|
|Kappa rules, experiments, three tracks|Optimisation and scaling|



The **course scorer** , published with the course package, reads your contract tables for a given `run_id` and computes every official metric (trigger precision and recall, catalog matching, Brier skill and calibration, magnitude error, lead time) the same way for every group. It judges results, not methods: any association rule, matcher or model is scored from the same tables. 

**Honesty note.** This is a teaching experiment on archived data, not a warning service. Nobody can _predict_ when and where the next big earthquake will hit, and this project does not try. It **forecasts** (UC3: how likely earthquakes are in the coming days, as probabilities) and **warns early** (UC4: once an earthquake has started, how big it is and when shaking arrives, seconds ahead). 

## 1. Seismology in ten minutes 

**Earthquake.** A sudden slip of rock along a crack in the crust, a **fault** . The slip starts at the **hypocentre** (underground, at some **depth** ); the point on the surface above it is the **epicentre** ; the moment it starts is the **origin time** . 

**P and S waves.** Every earthquake sends out a fast, weak **P wave** (about 6 km/s) and a slower, damaging **S wave** (about 3.5 km/s). Every station feels P first and S a few seconds later; the gap grows by about 1 second per 8 km of distance. Early warning lives in this gap. 

Page 2 of 15 

Seismic Pulse — Term Project (v4) 

### Lead time is the gap between your alert and the S wave reaching the city 

One earthquake, seen along a time line (not to scale) 



<!-- Start of picture text -->
Fault slips 3 s of P wave collected S wave reaches the city<br>P wave reaches first station Alert issued<br>time<br>3 s of P wave<br>pipeline latency<br>Lead time<br><!-- End of picture text -->

Early warning on one time line 

The further the city, the longer the lead time. Close to the epicentre the S wave arrives before any alert is possible: the **blind zone** . Every second your pipeline loses shortens the lead time. 

**Stations and channels.** A station is a site with sensors; this project uses the Southern California Seismic Network (code `CI` ). A recording stream is named 

`NETWORK.STATION.LOCATION.CHANNEL` , e.g. `CI.GSC..HHZ` ; you use **`HHZ`** channels: 100 samples per second, velocity sensor, vertical motion. 

**Waveforms.** A channel records 100 numbers per second, 8.64 million per day. The raw numbers are **counts** ; the station's **instrument response** converts them to ground velocity in m/s (a provided helper does this). Most of a waveform is noise (traffic, wind, ocean), and recordings have **gaps** . 

**Magnitude.** A logarithmic size scale: one step up means about 10× larger ground motion and about 32× more energy. Small earthquakes are common; M6+ are rare. 

**Catalog and phase picks.** The **catalog** is the official list of earthquakes (id, origin time, location, depth, magnitude). An automatic entry appears minutes after the event and can be **revised** hours or days later. A **phase pick** is the exact time a P or S wave reached one station; picks are your ground truth for detection. 

**STA/LTA.** The classic trigger: the average signal energy of the last ~1 s (short-term average) divided by that of the last ~30 s (long-term average). Above 4 the station **triggers ON** ; below 1.5 it triggers OFF. It means "louder than usual", nothing more. 

**Association.** A real earthquake triggers many stations within seconds; a passing truck triggers one. Triggers grouped across stations form a **candidate** earthquake. 

Page 3 of 15 

Seismic Pulse — Term Project (v4) 

**Early magnitude.** The first 3 s of P wave at a station give two features: **Pd** , the peak ground displacement, and **τc** (tau-c), the dominant period. Larger earthquakes give larger Pd and longer τc. 

**Forecasting.** Earthquakes cluster: after one, more are likely nearby ( **aftershocks** ), and sometimes a larger one follows (the first was then a **foreshock** : in Ridgecrest the M6.4 came about 34 hours before the M7.1). A forecast is a probability, judged by the **Brier score** , the mean of (probability − outcome)² with outcome 1 or 0 (lower is better). The **Brier skill score** , 1 − your score / base-rate score, shows whether you beat the long-term average; **calibration** asks whether your "10 %" forecasts come true about 10 % of the time. 

## 2. The data 

All raw data is public. Seismic data comes from the **Southern California Earthquake Data Center (SCEDC)** bucket `s3://scedc-pds` on AWS (region `us-west-2` , no account needed: `aws s3 ls --no-sign-request s3://scedc-pds/` ); the fault map comes from the California Geological Survey. **Waveforms** are raw observations; the **catalog** and **phase picks** are conclusions experts drew from them later. Your pipeline turns the first into the second and checks itself against the official answer. 

### 2.1 Raw sources 

- **D1 Continuous waveforms.** `continuous_waveforms/2019/2019_185/` to `2019_198/` (4–17 July), e.g. `CIGSC__HHZ___2019185.ms` : miniSEED, one file per channel and UTC day, 100 Hz `HHZ` samples in counts. **Use:** the waveform producer cuts them into 2 s chunks for `seis.waveform.chunks` (UC1, UC4). 

- **D2 Phase picks.** `event_phases/YYYY/YYYY_DOY/<EVID>.phase` , e.g. `event_phases/2019/2019_187/38457511.phase` : STP Phase text with P and S arrival 

- times per station. **Use:** ground truth only (UC1 precision and recall; confirming the P wave in UC4 training rows), never a feature. 

- **D3 Earthquake catalog.** `earthquake_catalogs/SCEC_DC/YYYY.catalog` , 2000–2020: text in UTC with date, time, event type, magnitude, latitude, longitude, depth, location quality and event id (EVID). **Use:** source of `catalog_feed.csv` (event type `eq` only) for UC2 matching, UC3 features and labels, and UC4 labels. 

- **D4 Station metadata.** `FDSNstationXML/CI/CI_<STA>.xml` , e.g. `FDSNstationXML/CI/CI_GSC.xml` : coordinates, sampling rate, operating period, 

- instrument response. **Use:** distances (association, `mean_log_dist` , S arrival at cities), counts → m/s, stations per year. 

- **D5 Fault map.** <u>CGS Fault Activity Map, layer "Quaternary Faults", exported to</u> GeoJSON. **Use:** `fault_km` per region cell (UC3). 

Page 4 of 15 

Seismic Pulse — Term Project (v4) 

You read D1 and D4 directly from S3. You never stream D2, D3 or D5 yourself: the course package turns them into fixed files, so every group uses exactly the same input. 

### 2.2 Course package 

One checksummed package, `course-assets-v1.zip` , is published together with this document. 

- **`manifest.csv`** (from D1, D4): the ~40 `CI` stations near Ridgecrest with SEED id, S3 

- key per day, sampling rate and known gaps. Read by the waveform producer. 

- **`catalog_feed.csv`** (from D3): one row per `(event_id, version)` with `available_at` , `origin_time` , latitude, longitude, depth and magnitude, plus slot ticks. 

- Read by the catalog producer. 

- **`training_windows/` ,** **`index.csv` ,** **`stations_by_year.csv`** (from D1, D2, D4): 70 s per 

- station (60 s before, 10 s after each P pick) for the M ≥ 2.5 events within 100 km of Ridgecrest, 2010–2018 (7,962 windows of 491 events; 259 windows come from the 13 events of M ≥ 4), and the stations available each year. Used for UC4 training rows. 

- **`regions.geojson` ,** **`faults.geojson` ,** **`cities.csv`** : 140 cells of 0.5° over 32–37°N, 114– 

- 121°W; fault lines from D5; 8 cities (Ridgecrest, Trona, Barstow, Bakersfield, Lancaster, San Bernardino, Los Angeles, Las Vegas). Used for UC3 cells and `fault_km` , and UC4 lead time. 

- **`seismohelpers`** (Python and Java, shared test vectors): chunking, band-pass filter, 

- recursive STA/LTA, counts → m/s, Pd and τc, distance, STP Phase parser. 

- **Fixtures:** ordering fixtures (in order, reversed, duplicated, jittered, gapped) with expected triggers, and catalog revision fixtures, for the acceptance checks. 

- **Output contract, course scorer,** **`docker-compose` :** contract table schemas (Section 7), the scoring script, the two reference producers, and Kafka, HDFS and Hive containers to which you add your engine. 

**The catalog feed is simulated.** `catalog_feed.csv` replays the catalog _as it would have become known over time_ : version 1 appears minutes after the earthquake with synthetic errors, the final version at most 7 days later with the real catalog values. The delays and revisions are simulated, not historical. Cite SCEDC (doi:10.7909/C3WD3xH1) and SCSN (doi:10.7914/SN/CI) in your report. 

### 2.3 Fixed data windows (UTC, the same for every group) 

|Purpose|Window|
|---|---|
|Live replay, ~40<br>`HHZ`stations near|2019-07-04 00:00 → 2019-07-18 00:00 (14 days)|
|Ridgecrest||



Page 5 of 15 

Seismic Pulse — Term Project (v4) 

|Purpose|Window|
|---|---|
|Dev tier (develop here; results on the full<br>tier)|CLC, TOW2, SRT, JRC2, SLA; 2019-07-06 only|
|Real-speed latency windows|2019-07-04 17:00–18:00 (M6.4); 2019-07-06<br>02:45–03:45 (M7.1)|
|Catalog feed; UC3 warm-up|2000-01-01 → 2020-01-15; warm-up from 2019-<br>06-04|
|UC3 model: train / validate / test|2000–2017 / 2018 / all of 2019|
|UC4 model: train / validate|2010–2017 / 2018|



## 3. Architecture 

#### One replayable log feeds both the live run and the bounded run 



<!-- Start of picture text -->
Kafka (KRaft) One shared module HDFS<br>run two ways<br>Waveform producer seis.waveform.chunks Avro (live)<br>Live run<br>miniSEED → chunks kept for the project triggers, candidates,<br>never stops predictions, health<br>detect, forecast,<br>estimate magnitude<br>Catalog producer seis.catalog.feed<br>writes Avro, topics<br>feed rows + ticks revisions, slot ticks Parquet (bounded)<br>profiles, evaluation,<br>Bounded run training sets<br>Derived topics<br>time range A to B<br>seis.triggers rebuild, train,<br>seis.candidates Model registry<br>reprocess, reconcile<br>seis.catalog.events writes Parquet model JSON files<br>seis.predictions model_registry table<br>Hive: external tables over every HDFS path<br>SQL through Beeline; every row tagged with its run_id<br><!-- End of picture text -->

##### System architecture 

Read it left to right: two producers fill the source topics, one module reads them live or bounded, and every result lands in HDFS behind a Hive table. 

Page 6 of 15 

Seismic Pulse — Term Project (v4) 

### 3.1 Kafka topics 

|Source topic (fixed)|Key|Kafka timestamp|Content|
|---|---|---|---|
|`seis.waveform.chunks`|SEED id|chunk start (event<br>time)|2 s chunks; 12 partitions|
|`seis.catalog.feed`|`event_id`|`available_at`|publications, revisions, 6-<br>hourly slot ticks|



Chunks are fixed at 2 s and keyed by SEED id, so every group feeds identical records and each channel stays in order on one partition. Derived topics are your design; the diagram shows a typical set. 

### 3.2 Time rules 

- **Two clocks.** Fields ending in `_event_ms` are on the 2019 time line; fields ending in `_wall_ms` record when your system did something. Never subtract one from the other, 

- except through the replay offset in UC4. 

- **Producers.** The reference producers in `producers/` fix the message format; use or port them, but keep it. A chunk is JSON `{seed_id, start_event_ms, sampling_rate, --` 

- `samples}` (counts). They replay at event time with `--speed 1 | 60 | max` and `jitter <s>` ; give both the same `--wall-zero` to keep the topics in step. The waveform producer writes a **heartbeat** `{"type":"heartbeat","event_ms":t}` to every partition once per event-second, the catalog producer once per event-minute; the catalog producer starts at 2019-06-04 to warm up UC3 and writes a **slot tick** at 00, 06, 12 and 18 UTC. 

- **A catalog record is a publication.** Its Kafka timestamp is `available_at` ; the earthquake's `origin_time` is in the payload. A forecast at time _t_ may use only versions with `available_at ≤ t` . 

### 3.3 The replay set 

Every result must be rebuildable from the **replay set** : waveform chunks, catalog feed, static files, and versioned rules and models. Keep both source topics in Kafka for the whole project, or archive the chunks in HDFS and replay them into Kafka with their original timestamps. The 14 days are about 4.8 billion samples (24 million messages, ~19 GB raw) before replication and checkpoints; measure on the Dev tier first. 

Page 7 of 15 

Seismic Pulse — Term Project (v4) 

## 4. Use cases 

Each use case gives a **reference method** : implement it first as your baseline and report its results; then, if you like, improve on it (association, matching, features or models) and report both. Thresholds live in a configuration file tagged with a `rule_version` ( `v1` at first). 

UC1 — Station triggers (15 points) 

**Goal:** turn raw waveforms into "something started shaking at this station" events. 

1. **Reorder per channel.** STA/LTA needs samples in time order: hold chunks until event time passes their end plus an allowed lateness `L` (compare 1 s and 5 s), then release them in order. Drop and count **duplicates** (same SEED id and start); count **too-late** chunks, send them to a side output and treat them as gaps. **Heartbeats** move time forward but never enter the signal. 

2. **Filter and STA/LTA** with the provided functions, carrying their state from chunk to chunk (a few numbers per channel). 

3. Emit `TRIGGER_ON` when STA/LTA > 4.0 and `TRIGGER_OFF` below 1.5. After a gap longer than 1 s, reset and stay silent for a 30 s warm-up. 

4. Every minute, emit station health: chunks, duplicates, too-late chunks, gap seconds, mean delay. 

**Acceptance:** the ordering fixtures give the expected triggers. Against the official P picks, matched **one-to-one** (closest pick within ±2 s, ties to the earlier trigger), report precision, recall and trigger latency. 

### UC2 — Candidates and catalog matching (15 points) 

**Goal:** decide which triggers are earthquakes and confirm them against the official catalog, which arrives late and changes. 

**Association.** Triggers from different stations within **15 s** of each other and within **150 km** of the first triggered station form a candidate. At the **3rd** station emit `PRELIMINARY` (UC4 scores it); at the **4th** emit `CONFIRMED` ; a candidate that never reaches 4 stations becomes `DISCARDED` . `candidate_id` = hash of the first trigger time and first station, so a replay gives the same ids. 

**Matching (reference method; the scorer uses the same rule).** A candidate and a catalog event can pair when the first trigger is 0–30 s after the origin time and the first station is within 150 km of the epicentre. Score each pair `|first_trigger − origin_time| / 30 s + distance / 150 km` and assign greedily from the lowest score, **one-to-one** (ties by 

Page 8 of 15 

Seismic Pulse — Term Project (v4) 

`event_id` , then `candidate_id` ). On a revision, re-match all pairs within ±60 s of the revised event, retracting the matches it replaces. Lifecycle ( `UNMATCHED` = no catalog event within 24 h of event time): 

```
PRELIMINARY → CONFIRMED → PENDING_VALIDATION → MATCHED | UNMATCHED
PRELIMINARY → DISCARDED          (never reaches 4 stations)
MATCHED → REVISED                (catalog revision)
UNMATCHED → MATCHED              (late catalog entry)
```

**Acceptance:** matched rate, false candidates per day, share of `DISCARDED` , time-to-match; one `REVISED` and one late `UNMATCHED → MATCHED` example; one busy aftershock hour that is one-to-one and identical after a replay. 

### UC3 — Regional profiles and forecasting (15 points) 

**Goal:** every 6 hours, give each of the 140 region cells the probability of an M ≥ 3 earthquake in the next 7 days, and check it against reality. 

1. **Latest-version map.** Per cell, keep `event_id → latest version` for **all** catalog events, found by your detector or not (the model is trained on the full catalog). A revision replaces its entry, possibly in another cell, so each earthquake counts once. 

2. **Features at each slot tick** (00, 06, 12, 18 UTC) for **every** cell, quiet ones included, recomputed from the map using only versions with `available_at ≤ t` and counted by `origin_time` : 

|Reference feature|Meaning|
|---|---|
|`n_1d`,<br>`n_7d`,<br>`n_30d`|Events of M ≥ 1.5 in the last 1, 7, 30 days|
|`n_m3_30d`,<br>`max_mag_7d`|M ≥ 3 events in 30 days; largest magnitude in 7 days|
|`hours_since_m3`|Hours since the last M ≥ 3 (capped at 8,760)|
|`rate_ratio_7d`|`n_7d`divided by the cell's long-term weekly<br>average|
|`fault_km`|Length of mapped faults in the cell (static)|



3. **Score** with the reference model `forecast_m3_7d` (a logistic regression on these features) and store beside it the **base-rate forecast** `1 − exp(−7λ)` , with λ the cell's long-term daily rate of M ≥ 3. Forecasts are never rewritten. Extra features or models are welcome as extra model versions; always report the reference model and the base rate too. 

Page 9 of 15 

Seismic Pulse — Term Project (v4) 

4. **Labels.** 1 if the cell has an M ≥ 3 event with origin time in ( _t_ , _t_ + 7 days], else 0, decided at `label_cutoff = t + 14 days` (7-day horizon plus up to 7 days of revisions). Before that it is `PENDING_LABEL` , never 0. 

5. **Warm-up.** Slots before 2019-07-04 00:00 only build state; tag them `is_warmup` and leave them out of live metrics. 

**Acceptance:** `n_30d` of three cells at the first live slot equals an independent Hive query; the revision fixtures (M2.9 → M3.1; an event moving between cells) keep the counts right; Brier and Brier skill scores for 2018 and 2019 (mature labels only), a 10-bin calibration plot for 2019, and a plot of the Ridgecrest cell for 4–17 July 2019 with the M6.4 and M7.1 marked, plus a paragraph on what the model saw before each. 

### UC4 — Experimental early magnitude and alert latency (10 points) 

**Goal:** estimate magnitude from the first 3 s of P wave, decide whether to alert, and measure how fast your pipeline does it: an experiment in low-latency processing, not a validated warning algorithm. 

- **When:** on each `PRELIMINARY` candidate, once the 3 s window of its 3rd station is complete. 

- **Features:** `log10(Pd)` and `τc` averaged over the first 3 stations (in trigger order, each from its own trigger), plus `mean_log_dist` , the mean `log10(1 + d)` of the distances (km) from the first station to stations 2 and 3. Nothing comes from the catalog. 

- **Reference model:** `M̂ = a + b·mean(log10 Pd) + c·mean(τc) + d·mean_log_dist` ; alert if `M̂ ≥ 4.0` . Other features or regressors are welcome as extra model versions; report the reference model too. 

- **Training rows (one per candidate):** replay each event's training windows (all stations available that year) through **the same UC1 + UC2 code** as a small bounded run; its `PRELIMINARY` candidate gives the features and the catalog magnitude the label. Picks 

- only confirm the P wave (±1 s); report excluded events by magnitude and station. 

- **Timing:** record `third_chunk_arrival_wall_ms` , `ready_wall_ms` (window complete) and `alert_emitted_wall_ms` . Scoring latency = emitted − ready; end-to-end latency = emitted − third chunk arrival. 

- **Lead time,** only in the two `--speed 1` windows, with the S arrival estimated from the catalog hypocentre at 3.5 km/s (evaluation only); the producer logs the replay offset once: 

```
replay_offset_ms = producer_start_wall_ms − replay_start_event_ms
alert_event_ms = alert_emitted_wall_ms − replay_offset_ms
lead_time_s = (s_arrival_event_ms(city) − alert_event_ms) / 1000
```

Page 10 of 15 

Seismic Pulse — Term Project (v4) 

Negative lead times are valid results; lead time says nothing about how strong the shaking will be. 

**Acceptance:** magnitude error (mean absolute error) on 2018 and on the 2019 live window; hits, misses and false alarms against catalog events of M ≥ 4 (alerts on `DISCARDED` candidates are false); median and 95th-percentile latencies; lead time per city for the M6.4 and M7.1, naming blind-zone cities; a latency budget (3 s window, up to 2 s chunking, `L` , processing) for `L` = 1 s and 5 s; and whether your model **underestimated the large earthquakes** , as 3-second windows tend to. 

### 4.5 The shared ML platform 

The two models use different data but share one set of mechanisms, built once: 

- **One model format** — a small JSON file ( `model_name` , `model_version` , `type` , `feature_version` , `features` , `coefficients` ) — and **one scoring function** that 

- returns a value ( `linear` ) or a probability ( `logistic` ). Because models are JSON, every track scores identically. 

- **Shared tables with a** **`model_name` column** (training sets, registry, predictions, labels, evaluation) and **one delayed-label join** that evaluates a prediction when its label arrives and again when the label changes. 

- **The same feature functions** in training and live, and point-in-time training sets. Training is a bounded job: Spark MLlib in Track A, Python (NumPy or scikit-learn) in Tracks B and C. 

- **v2 and reprocessing** for one model of your choice (Section 5). 

## 5. Kappa and experiments 

The Kappa rule: **every result can be rebuilt by replaying the replay set through the same** `--` **code.** The **live run** reads the topics as they come ( `--speed 60` or `max` for the 14 days, `speed 1` only in the latency windows) to detect, forecast and estimate, writing Avro and Kafka topics. The **bounded run** reads the same topics from time A to B as fast as possible, then stops; it rebuilds, trains, reprocesses and reconciles, writing Parquet. 

**Same code means the same functions and the same streaming semantics.** The bounded run is your streaming job on bounded input: Spark with `Trigger.AvailableNow` , Kafka Streams stopping at end offsets recorded at start, Flink with a bounded `KafkaSource` in `STREAMING` mode. No separate `spark.read` pipeline for stateful logic; Flink's `BATCH` mode fires timers differently and is only an optional extra. 

Page 11 of 15 

Seismic Pulse — Term Project (v4) 

### Required experiments 

1. **Reconciliation (Kappa).** Run the 14 days live, then bounded, on the canonical input (no jitter, same configuration and initial state). Compare the **logical final state** by deterministic keys (triggers, final candidate states, matches, slot features, forecasts), ignoring wall-clock fields and file order, and classify every difference. 

2. **Late-data sensitivity (robustness).** Replay one day with `--jitter 0` and `--jitter 5` , and with `L` = 1 s and 5 s; report trigger and candidate counts and too-late chunks. This is a sensitivity study, not an equality test. 

3. **Reprocessing with v2 (Kappa).** Change one detector rule (e.g. on-threshold 4.0 → 3.5) and train v2 of one model with one new, defaulted prediction field. Run them from the earliest offset as a new consumer group or application id beside v1 ( `rule_version=v2` , `model_version=v2` ) and compare in Hive; explain the switch and roll-back, and how 

Avro schema resolution keeps old files readable through the same Hive table. 

4. **Fault tolerance (robustness).** Kill the live job during the M7.1 hour and restart it; show with Hive queries that no trigger, candidate, alert or forecast was lost or duplicated, name the guarantee you achieved and report the recovery time (kill → first new output). 

5. **Performance (robustness).** Throughput of the 14 days at `--speed max` with parallelism 1, 2 and 4 on 12 partitions; latencies in the two `--speed 1` windows; HDFS bytes and the time of one query in Avro vs Parquet. 

6. **Provenance.** Every run writes one row to `experiment_runs` (Section 7); every number in your report names its `run_id` . 

## 6. Technology tracks 

Choose **one** track and justify it in your report. Kafka (KRaft mode), HDFS, Hive, Avro and Parquet are the same in all tracks; only the processing engine changes, and Hive declares external tables over the files your jobs write. The three rules under the table hold in every track. 

||Track A — Spark|Track B — Kafka<br>Streams|Track C — Flink|
|---|---|---|---|
|Engine|Structured Streaming 4.x;|Kafka Streams|Flink 2.x DataStream;|
||PySpark or Scala|4.x; Java or Scala|Java or PyFlink|
|Keyed|`transformWithStateInPandas`|Processor API +|`KeyedProcessFunction`|
|state||state store|+ timers|



Page 12 of 15 

Seismic Pulse — Term Project (v4) 

||Track A — Spark|Track B — Kafka<br>Streams|Track C — Flink|
|---|---|---|---|
|Bounded|Same query,|New|Bounded<br>`KafkaSource`,|
|run|`Trigger.AvailableNow`|`application.id`;<br>stop at end<br>offsets|`STREAMING`mode|
|To HDFS|File sink|Connect HDFS 3<br>sink (check<br>licence) or own<br>sink|`FileSink`|
|Recovery|Checkpoints|Changelog topics|Checkpoints|
|Pros /<br>cons|Python helpers; micro-batch<br>latency|No cluster; no<br>bounded mode or<br>HDFS writer|Lowest latency; API<br>changed (1.x → 2.x)|



- **Keep state small:** recursive STA/LTA, never raw sample buffers; small state means fast recovery. 

- **Make timers fire on quiet partitions:** heartbeats plus your engine's setting — Flink `withIdleness(…)` , Kafka Streams `max.task.idle.ms` ; Spark keeps one global 

- watermark across inputs ( `spark.sql.streaming.multipleWatermarkPolicy` ). 

- **Track B:** set `processing.guarantee=exactly_once_v2` and `num.standby.replicas=1` , run two instances and measure failover time. 

**Technology spike (do it first).** On a few minutes of Dev data, prove that your engine and version can carry keyed state, fire an event-time timer on a quiet partition, run one stateful job live and bounded with identical output, and write Avro that a Hive table reads. Describe it in the final report; it is graded within the Kappa points. 

**Versions:** Kafka 4.1+, Spark 4.0+, Flink 2.1 or 2.2, Hadoop 3.4, Hive 4.0.1+, Python 3.11+. Others are allowed if you name and justify them. 

## 7. Storage and Hive tables 

The live run writes **Avro** (row-oriented, good for appends and schema changes); the bounded run writes **Parquet** (columnar, good for scans). Tables are `EXTERNAL` under `/seismic/` ; times are epoch ms ( `BIGINT` ) in Avro and `TIMESTAMP` in Parquet; every row carries a `run_id` ; partitions are `dt` plus `rule_version` (UC1–UC3) or `model_name` and `model_version` (predictions), registered with `MSCK REPAIR TABLE` . 

Page 13 of 15 

Seismic Pulse — Term Project (v4) 

The **output contract** is six tables that the course scorer reads: keep their names and at least these columns (besides `run_id` and the partition columns). Every other table is your design. 

- **`triggers_avro`** : `trigger_id, seed_id, kind, trigger_event_ms, peak_ratio,` 

- `emitted_wall_ms` 

- **`candidates_avro`** : `candidate_id, state, first_trigger_event_ms, stations,` 

- `catalog_event_id, catalog_version` 

- **`station_health_avro`** : `seed_id, minute_event_ms, chunks, duplicates,` 

- `chunks_too_late, gap_seconds, mean_delay_ms` 

- **`predictions_avro`** : `entity_id, features, prediction, baseline, alerted,` 

- <mark>`is_warmup, event_ms, third_chunk_arrival_wall_ms, ready_wall_ms,`</mark> `emitted_wall_ms` 

- **`region_profiles_pq`** : `region_cell, slot_start` and the UC3 features 

- **`experiment_runs`** (Parquet): `track, run_kind, assets_version, code_commit,` 

- `source_offsets, replay_speed, replay_offset_ms, reorder_lateness_ms` ; rule, feature and model versions; start and end time 

## 8. Plan, submission and grading 

Groups of up to four students. There is **one final submission** and **one presentation** ; the **submission deadline and the presentations are on 30 December 2026** . 

### 8.1 Suggested plan (not graded) 

1. **Weeks 1–2:** cluster, technology spike, Dev-tier chunks in Kafka and HDFS. 

2. **Weeks 3–4:** UC1 with the ordering fixtures, scored against picks. 

3. **Week 5:** UC2 and the UC3 profiles, with the catalog feed and warm-up. 

4. **Weeks 6–7:** the ML platform and both models, trained as bounded runs. 

5. **Weeks 8–9:** full tier, the experiments of Section 5, report and presentation. 

### 8.2 Final submission 

- **One** **`.zip` :** code (producers, shared module, live and bounded launchers, training jobs, v2 deployment) and configuration (cluster and topic setup, Hive DDL, Avro schemas, rule files, model JSON files). 

- **Report (PDF or Markdown) in the** **`.zip` :** names and student numbers; your track and why; the technology spike; a deployment diagram; how to run everything; one section per acceptance check (Section 4) and per experiment (Section 5), each with its 

Page 14 of 15 

Seismic Pulse — Term Project (v4) 

`run_id` , the scorer's output and Hive screenshots; a short discussion of the hardest data problems and what another track would have done differently. 

**Presentation:** your design and results, with a live demo: replay a short window, show triggers and candidates arriving, and query them in Hive. 

### 8.3 Grading (100 points, no bonus) 

UC1 15 · UC2 15 · UC3 15 · UC4 10 · Kappa 15 · Robustness 20 · Report and demo 10. Use cases are graded on their acceptance checks; **Kappa** on the spike, reconciliation, v2 reprocessing, the ML platform and provenance; **Robustness** on experiments 2, 4 and 5; **Report and demo** on clarity, honesty about limits and the live demo. Grading weighs the **data system** (correctness, replayability, measured behaviour), with official metrics from the course scorer: a modest model in a clean, reproducible pipeline beats a better number nobody can reproduce. 

## 9. Pitfalls, reading map and sources 

#### **Pitfalls.** 

- **Local time.** Ridgecrest is UTC−7: the M7.1 is on 5 July locally but 6 July in UTC. Use UTC everywhere. 

- **Accuracy for forecasts.** Most slots have no M ≥ 3 event, so accuracy looks good and means nothing; use the Brier skill score and calibration, and never count `PENDING_LABEL` as 0. 

- **Random splits.** Aftershocks leak across a random train/test split; split by time. 

- **Tiny files.** Streaming sinks can leave thousands of tiny HDFS files; roll files by size or time. 

**Reading map.** Kleppmann, _Designing Data-Intensive Applications_ , ch. 4 (Avro), 11 (event time, joins), 12 (reprocessing, Kappa) · White, _Hadoop: The Definitive Guide_ , ch. 12 (Avro), 13 (Parquet), 17 (Hive) · _Kafka: The Definitive Guide_ , ch. 3, 6, 8, 14 · Hueske and Kalavri, _Stream Processing with Apache Flink_ , ch. 3, 6, 7 · Ryza et al., _Advanced Analytics with Spark_ (MLlib). 

**Sources.** <u>SCEDC cloud archive</u> · AWS Open Data: Southern California Earthquake Data · <u>California Geological Survey — Fault Activity Map</u> · Flink execution mode · Spark 4.0.0 <u>release notes</u> · Kafka 4.1 upgrade notes 

Page 15 of 15 

