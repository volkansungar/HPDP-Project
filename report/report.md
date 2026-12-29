# Seismic Pulse: Term Project Report

**Volkan Sungar, 05220000285**
High Performance Data Processing · Track C (Apache Flink 2.2, Java) · December 2026

## 1. Summary

Seismic Pulse replays 14 days of recordings from 40 seismic stations around the 2019 Ridgecrest earthquakes through Kafka. One Flink job detects station triggers (UC1), groups them into earthquake candidates and matches them to the catalog (UC2), forecasts M ≥ 3 earthquakes per region (UC3), and estimates magnitude from the first three seconds of signal (UC4). The same job runs live, writing Avro, or bounded, writing Parquet.

| Question | Result | Run |
|---|---|---|
| Do the live and bounded runs agree? | Identical in all six compared tables | `rec-live-2`, `rec-bounded` |
| Does a crash lose or duplicate rows? | 0 lost, 0 duplicated; first new output after 23.5 s | `fault-live`, `fault-bounded` |
| Station triggers against official P picks | Precision 0.244, recall 0.474 | `rec-live-2` |
| M ≥ 2.5 catalog events found within 100 km | 80.8 % | `rec-live-2` |
| 7-day forecast against the base rate, 2019 | Brier skill +0.344 | `uc3-history-6` |
| Magnitude error (MAE), 2018 / live window | 0.232 / 0.936 | `uc4-train-v1` / `rec-live-2` |
| M7.1 alert, `L` = 1 s | 8.1 s after origin, 49 s before the S wave reaches Los Angeles | `rt1-m71-L1000` |
| 14 days at full speed, parallelism 4 | 127 and 157 s | `perf-b-p4`, `perf-a-p4` |

The main weaknesses are many false candidates, magnitudes far too low for the two largest earthquakes, and no useful warning close to the epicentre. Sections 6 to 8 give the details.

This is a teaching experiment on archived data, not a warning service.

## 2. Track and why

I chose **Track C: Flink 2.2.2, DataStream API, Java 21**.

- **Event-time timers and keyed state are the core of the project.** Reordering chunks, closing a 15 s association window, waiting 24 h before `UNMATCHED` and deciding a label after 14 days are all event-time timers over keyed state.
- **Latency matters in UC4.** Flink handles records one at a time, so there is no micro-batch interval in the latency budget.
- **Live and bounded are one program.** A bounded `KafkaSource` in `STREAMING` mode keeps the same operators, watermarks and timers.
- **Exactly-once files on HDFS are built in** through checkpoints and `FileSink`.

The cost was a steeper API, a cluster to run, and memory settings that needed care (Section 9).

| Component | Version |
|---|---|
| Kafka (KRaft) | 4.1.0 |
| Flink | 2.2.2, Java 21 |
| Hadoop HDFS | 3.4.1 |
| Hive | 4.0.1 |
| Python (training, tools) | 3.14 |

## 3. Technology spike

Before building the use cases I tested the risky parts on the five Dev stations with a small stateful job.

| What had to work | Result |
|---|---|
| Keyed state carried from chunk to chunk | STA/LTA continues across chunks and across a restart |
| Event-time timer on a quiet partition | Fires, because heartbeats advance every partition's watermark |
| Same job live and bounded | Identical: 477 triggers and 300 station-minutes, although the live job was killed once |
| Avro written by Flink, read by Hive | Works; Parquet also works |
| Recovery after a kill | 29 s |

The spike ran before the run registry existed, so it has no row in `experiment_runs`. Experiments 1 and 4 repeat the same claims at full scale with registered runs.

## 4. Architecture

```mermaid
flowchart LR
  subgraph P[Producers]
    W[Waveform producer<br/>miniSEED to 2 s chunks]
    C[Catalog producer<br/>publications and slot ticks]
  end
  subgraph K[Kafka 4.1, KRaft]
    T1[(seis.waveform.chunks<br/>12 partitions)]
    T2[(seis.catalog.feed)]
    T3[(seis.triggers<br/>seis.candidates<br/>seis.predictions)]
  end
  subgraph F[Flink 2.2: one JobManager, one TaskManager with 4 slots]
    U1[UC1 triggers<br/>keyed by station]
    U2[UC2 association<br/>and matching]
    U3[UC3 profiles<br/>and forecasts]
    U4[UC4 magnitude<br/>and alert]
  end
  subgraph H[HDFS 3.4]
    A[/seismic/live<br/>Avro/]
    B[/seismic/bounded<br/>Parquet/]
    CP[checkpoints]
  end
  W --> T1 --> U1 --> U2
  C --> T2 --> U2
  T2 --> U3
  U1 --> U4
  U2 --> U4
  F -- live --> A
  F -- bounded --> B
  F -.-> CP
  F -. optional .-> T3
  A --> HV[Hive 4 external tables]
  B --> HV
  B --> TR[Python training] -- model JSON --> F
```

All services run as Docker containers on one laptop (Intel i7-1255U, 12 threads, 16 GB RAM).

| Design decision | Reason |
|---|---|
| Per station, state is a few filter and STA/LTA numbers plus chunks not yet released | Small state gives fast checkpoints and recovery |
| Association and matching run at parallelism 1 | Both rules compare candidates across all stations, so they need one ordered view |
| Matching is incremental and gives the same result as the scorer's greedy rule | Only the neighbourhood of a changed event is recomputed |
| `candidate_id` is a hash of first trigger time and first station | A replay gives the same ids |
| Every row carries `run_id`; files start with the run id | Runs live side by side and never overwrite each other |
| Detector and association thresholds live in `rules/rules_<rule_version>.json` | A new rule is a new file, not a code change; the matching limits stay fixed because the scorer uses the same ones |
| Derived Kafka topics are optional (`--publish true`) and at-least-once | They serve the live view; HDFS holds the exactly-once record |

**Shared ML platform.** Both models are JSON files packaged with the job. `model_registry` lists each model with the run that produced its training data. Training reads features written by the same operators that run live. The Hive view `forecast_evaluation` joins forecasts with their later labels; a forecast without a label is `PENDING_LABEL`, never 0.

## 5. How to run

Requirements: Docker with Compose, Java 21, Maven, Python 3.11 or newer, about 40 GB of free disk space and 16 GB of RAM.

```bash
# 1. Python environment and course checks
python3 -m venv .venv && .venv/bin/pip install "obspy>=1.4" fastavro pyarrow confluent-kafka scikit-learn matplotlib pytest
(cd course-assets-v1 && sha256sum -c SHA256SUMS)

# 2. Job and cluster (set JAVA_HOME to a Java 21 JDK)
(cd app && mvn -q package)
infra/cluster.sh up -d --build

# 3. Hive tables
infra/hive.sh < course-assets-v1/contract/contract.hql
infra/hive.sh < infra/hive/extend.hql
infra/hive.sh < infra/hive/bounded.hql
infra/hive.sh < infra/hive/ml_platform.hql
.venv/bin/python tools/register_models.py

# 4. Load the replay set: waveforms from S3, 14 days of chunks, catalog feed, training windows
.venv/bin/python tools/download_waveforms.py
.venv/bin/python tools/load_full.py
.venv/bin/python course-assets-v1/producers/catalog_producer.py --start 2019-06-04T00:00:00Z --end 2020-01-15T00:00:00Z --speed max
.venv/bin/python tools/load_history.py
.venv/bin/python tools/load_training.py

# 5. One live and one bounded run, each registered in experiment_runs
A="--uc 1,2,3,4 --forecast-models v1 --eew-models v1 --warmup-until 2019-07-04T00:00:00Z"
.venv/bin/python tools/run.py live my-live -- $A
.venv/bin/python tools/run.py bounded my-bounded -- $A --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z

# 6. Export, compare, score
tools/export.sh
.venv/bin/python tools/compare_runs.py build-out/export my-live my-bounded
.venv/bin/python tools/score.py --export build-out/export --assets course-assets-v1/data --run-id my-live --uc 1,2,3,4
```

New partitions become visible in Hive after `MSCK REPAIR TABLE <table>`.

| Task | Command |
|---|---|
| Live demo, about two minutes | `tools/demo.sh` |
| Fault test (Experiment 4) | `tools/fault_test.sh TOPIC RUN_ID` |
| Real-speed windows (Experiment 5), one hour | `tools/realtime.sh TAG` |
| Avro against Parquet (Experiment 5) | `tools/bench_formats.sh` |
| Ordering and revision fixtures | `tools/check_uc1.py`, `tools/check_uc3_fixtures.py` |
| Training | `training/train_forecast.py`, `training/train_eew.py` |

**About the scorer.** `tools/score.py` runs the course scorer with the same rules, but replaces two quadratic loops and reads only the requested run. The original kept every run in memory and exceeded the laptop's RAM. With `--verify` it also runs the original loops and stops on any difference. The complete scorer output for each scored run is in `results/`.

## 6. Acceptance checks

### 6.1 UC1: station triggers

**Ordering fixtures:** 20 of 20 pass. They cover in-order, reversed, duplicated, jittered and gapped input for `L` = 1 s and 5 s, including a state save and restore in the middle.

**Against the official P picks** (`rec-live-2`, 14 days, one-to-one within ±2 s):

| Metric | Value |
|---|---|
| `TRIGGER_ON` | 420,616 |
| Official P picks | 216,563 |
| Matched | 102,575 |
| Precision | 0.244 |
| Recall | 0.474 |
| Trigger minus pick, median / 95th percentile | 120 ms / 1,470 ms |
| Duplicates / too-late chunks / gap seconds | 14 / 0 / 587,739 |

Low precision is expected from STA/LTA: it means "louder than usual", so S waves, traffic and earthquakes without a pick also trigger it. Recall is limited during the aftershock sequence, because a station that is still ON cannot trigger again and a high long-term average hides the next small event.

### 6.2 UC2: candidates and catalog matching

`rec-live-2`, 14 days:

| Metric | Value |
|---|---|
| Candidates | 46,755 |
| `DISCARDED` share | 20.0 % |
| Matched rate | 39.3 % |
| False candidates per day | 1,623 |
| M ≥ 2.5 events found within 100 km | 80.8 % |
| Time from first trigger to our first match, median / 95th percentile | 343 s / 577 s |
| Time to match as the scorer defines it, median / 95th percentile | 56,301 s / 474,042 s |

The two times differ because the scorer measures to the publication of the catalog version in the candidate's highest-ranked row. For most candidates that is a late revision, not the first match.

**Agreement with the official matching.** In the final state by event time, all 14,685 matches of `rec-live-2` equal the official ones. The scorer prints 99.5 % because it takes the row with the highest catalog *version number*. When a revision moves a candidate to another event whose version number is lower, the scorer reads the older row.

**Where unmatched candidates come from** (`rec-live-2`):

| Not discarded and unmatched | Count | Share |
|---|---|---|
| A catalog event fits, but another candidate already has it | 8,785 | 39 % |
| No catalog event fits | 13,940 | 61 % |

So more than a third are second candidates of an earthquake that was already found: distant stations trigger after the 15 s window, or lie beyond 150 km of the first station. The rest are noise or earthquakes too small for the catalog; my data cannot separate the two. In the 17.5 hours before the M6.4 there were already 300 candidates without a catalog event.

**A revision, and a late match** (`rec-live-2`, from Hive):

| State | Event | Version | Time (UTC) |
|---|---|---|---|
| `PRELIMINARY` | | | 2019-07-06 19:46:34 |
| `CONFIRMED` | | | 2019-07-06 19:46:35 |
| `PENDING_VALIDATION` | | | 2019-07-06 19:46:48 |
| `MATCHED` | 38467359 | 1 | 2019-07-06 19:53:08 |
| `REVISED` | 38467359 | 2 | 2019-07-06 21:55:20 |

| State | Event | Version | Time (UTC) |
|---|---|---|---|
| `PRELIMINARY` | | | 2019-07-08 02:46:27 |
| `CONFIRMED` | | | 2019-07-08 02:46:28 |
| `PENDING_VALIDATION` | | | 2019-07-08 02:46:41 |
| `UNMATCHED` | | | 2019-07-09 02:46:26 |
| `MATCHED` | 38482207 | 1 | 2019-07-09 22:24:21 |

**Busy aftershock hour** (6 July, 04:00–05:00 UTC, `busy-hour`): 182 candidates, 115 matches, all one-to-one and all equal to the official matches. The replay `busy-hour-replay` is identical in triggers (4,047 rows), candidates (837) and station health (2,400).

![Screenshot 1](screenshots/01-lifecycle.png)

*Screenshot 1. Hive: a revised match and a late match (`rec-live-2`).*

### 6.3 UC3: regional forecasts

**Independent count.** `n_30d` at the first live slot (2019-07-04 00:00), against a plain SQL count over the raw publications (`uc3-history-6`):

| Cell | Pipeline | Independent SQL |
|---|---|---|
| 35.5_-118.0 (Ridgecrest) | 3 | 3 |
| 34.0_-117.5 | 19 | 19 |
| 33.0_-116.5 | 17 | 17 |

**Revision fixtures:** 9 of 9 checks pass, including M2.9 → M3.1 and an event that moves to another cell.

**Scores** (`uc3-history-6`, mature labels only; trained on 2000–2017, regularisation chosen on 2018, 2019 only reported):

| Year | Forecasts | Brier, model | Brier, base rate | Skill |
|---|---|---|---|---|
| 2018 | 204,400 | 0.01115 | 0.01579 | +0.294 |
| 2019 | 204,400 | 0.01512 | 0.02304 | +0.344 |
| 2019, live slots from 4 July (`rec-live-2`) | 101,360 | 0.01668 | 0.02904 | +0.426 |

The Hive view `forecast_evaluation` gives the same skills in SQL and shows the 7,840 forecasts of 2020 as `PENDING_LABEL`. The 14-day pipeline starts from the 2019-06-04 warm-up. It gives the same profiles, forecasts and labels for all live slots as the run that read all history since 2000 (`rec-bounded` against `uc3-history-6`: 109,200 profiles, 109,200 forecasts, 101,360 labels).

![Calibration 2019](figures/uc3-calibration-2019.png)

**Calibration.** Forecasts below 20 % are close to reality. Between 20 % and 80 % the model is too cautious: forecasts around 35 % came true 53 % of the time. The higher bins contain few forecasts, and many come from the same aftershock sequence, so they are not independent.

![Ridgecrest cell](figures/uc3-ridgecrest.png)

**What the model saw.** At the last slot before the M6.4 (4 July, 12:00) the Ridgecrest cell looked quiet: one event in 7 days, three in 30 days, no M ≥ 3 within the last year. The forecast was 1.8 %, below the base rate of 5.0 %. The model did not see the M6.4 coming, and nothing in these features could have shown it. At the last slot before the M7.1 (6 July, 00:00) it saw 654 events in one day and 110 of M ≥ 3 in 30 days, and gave 93.9 %. That is a forecast of *at least one* M ≥ 3 aftershock. It does not say that a larger earthquake was coming.

![Screenshot 2](screenshots/02-forecast.png)

*Screenshot 2. Hive: forecast evaluation per year.*

### 6.4 UC4: early magnitude and alerts

**Training** (`uc4-train-v1`): the 491 training events went through the same UC1 and UC2 code. 429 were used: 400 from 2010–2017 for fitting and 29 from 2018 for validation.

| Excluded because | M2–2.9 | M3–3.9 | M4+ | Total |
|---|---|---|---|---|
| A trigger is more than 1 s from its P pick | 38 | 20 | 1 | 59 |
| Fewer than 3 stations with a window | 2 | 0 | 0 | 2 |
| No `PRELIMINARY` candidate | 1 | 0 | 0 | 1 |

Stations with the most off-pick triggers: JRC2 (15), CLC (12), ISA (9), MPM (8), TEH (7).

**Magnitude error (MAE):** 0.232 on 2018, against 0.363 for always guessing the training mean. In the live window it is 0.936 (`rec-live-2`). The reason is visible by magnitude:

| Catalog magnitude | Candidates | Mean error | MAE |
|---|---|---|---|
| 0–0.9 | 1,655 | +1.68 | 1.68 |
| 1–1.9 | 8,945 | +1.04 | 1.04 |
| 2–2.9 | 3,275 | +0.41 | 0.44 |
| 3–3.9 | 717 | −0.07 | 0.30 |
| 4–4.9 | 75 | −0.42 | 0.49 |
| 5 and above | 5 | −1.60 | 1.60 |

The training set contains only M ≥ 2.5, so the model never learned small earthquakes and overestimates them. **It underestimates the large ones clearly.** The first alert gave 4.4 for the M6.4 and 4.8 for the M7.1. Three seconds of P wave cover only the start of a large rupture, and only 13 training events are M ≥ 4.

**Alerts for M ≥ 4** (`rec-live-2`): 32 hits, 75 misses, 173 false alarms.

**Latency at real speed:**

| Run | Scoring, median / p95 | End to end, median / p95 |
|---|---|---|
| `rt1-m64-L1000` | 18 / 31 ms | 1,030 / 2,021 ms |
| `rt1-m64-L5000` | 20 / 34 ms | 5,034 / 6,018 ms |
| `rt1-m71-L1000` | 17 / 30 ms | 1,033 / 2,025 ms |
| `rt1-m71-L5000` | 16 / 28 ms | 5,031 / 6,024 ms |

**Lead time in seconds** (negative: the S wave arrived first):

| City | M6.4, `L` = 1 s | M6.4, `L` = 5 s | M7.1, `L` = 1 s | M7.1, `L` = 5 s |
|---|---|---|---|---|
| Ridgecrest | **−7.2** | **−11.2** | **−2.5** | **−6.5** |
| Trona | **−8.2** | **−12.2** | **−1.7** | **−5.8** |
| Barstow | 15.8 | 11.7 | 23.7 | 19.7 |
| Lancaster | 23.6 | 19.6 | 29.4 | 25.4 |
| Bakersfield | 27.6 | 23.6 | 30.9 | 26.8 |
| San Bernardino | 38.1 | 34.1 | 45.4 | 41.4 |
| Los Angeles | 43.0 | 39.0 | 49.1 | 45.1 |
| Las Vegas | 49.6 | 45.6 | 56.5 | 52.5 |

**Ridgecrest and Trona are in the blind zone** in every case. Its radius around the epicentre was 44 km for the M6.4 and 27 km for the M7.1 with `L` = 1 s, and 59 km and 41 km with `L` = 5 s.

**Latency budget for the first alert** (seconds after the origin time):

| Step | M6.4, `L` = 1 s | M6.4, `L` = 5 s | M7.1, `L` = 1 s | M7.1, `L` = 5 s |
|---|---|---|---|---|
| Third station triggers | 7.1 | 7.1 | 3.5 | 3.5 |
| + 3 s P-wave window | 10.1 | 10.1 | 6.5 | 6.5 |
| + chunk is complete and arrives (up to 2 s) | 11.0 | 11.0 | 7.0 | 7.0 |
| + lateness `L` and next clock signal | 13.0 | 17.0 | 8.0 | 12.0 |
| + scoring and alert | 13.05 | 17.05 | 8.05 | 12.07 |

Waiting is almost the whole budget; computing takes about 20 ms. Going from `L` = 1 s to 5 s costs every city about 4 s.

**Why the M6.4 alert is slower.** The closest stations (CLC, SRT, CCC) triggered 3.1 to 4.8 s after the origin. However, an unrelated candidate had opened 9.5 s *before* the earthquake and its 15 s window was still open, so it absorbed them. The M6.4 got its own candidate only at 6.7 s, from more distant stations. Without this, the third station would have counted at 4.8 s instead of 7.1 s. It is a weakness of the reference association rule, and the first thing I would improve.

## 7. Kappa experiments

### 7.1 Experiment 1: reconciliation

`rec-live-2` (live, Avro) against `rec-bounded` (bounded, Parquet), 14 days, compared by key without wall-clock fields:

| Table | Rows in each run | Missing | Different |
|---|---|---|---|
| Triggers | 841,176 | 0 | 0 |
| Station health | 806,400 | 0 | 0 |
| Candidates (whole lifecycle) | 185,932 | 0 | 0 |
| Region profiles | 126,000 | 0 | 0 |
| Forecast labels | 118,160 | 0 | 0 |
| Predictions | 172,735 | 0 | 0 |

There are no differences to classify. The comparison covers every lifecycle step, not only the final state. I stopped and registered `rec-live-2` by hand, because my run tool was waiting for the wrong watermark. The rows were already complete; its recorded duration is submission to last row.

### 7.2 Experiment 3: reprocessing with v2

v2 lowers the ON threshold from 4.0 to 3.5. It also uses a retrained magnitude model that gives rare large events more weight and adds one new field, `prediction_sigma`. `v2-live` read the topics from the earliest offset as a new consumer group, beside v1.

| | v1 (`rec-live-2`) | v2 (`v2-live`) |
|---|---|---|
| `TRIGGER_ON` | 420,616 | 478,679 |
| Trigger precision / recall | 0.244 / 0.474 | 0.225 / 0.496 |
| Candidates | 46,755 | 52,603 |
| Confirmed | 37,410 | 42,729 |
| False candidates per day | 1,623 | 1,948 |
| M ≥ 2.5 events found | 80.8 % | 82.1 % |
| MAE 2018 | 0.232 (29 events) | 0.258 (27 events) |
| MAE live window | 0.936 | 1.094 |
| Mean error for M4–4.9 | −0.42 | −0.13 |
| M ≥ 4 hits / misses / false alarms | 32 / 75 / 173 | 56 / 51 / 589 |

v2 is more sensitive, not better: it finds 24 more M ≥ 4 events and raises 416 more false alarms. I would keep v1 as the default. v2 still underestimates M ≥ 5 events by 1.3 on average.

**Deployment.** `--rule-version v2` loads `rules_v2.json` and `--eew-models v2` loads the second model:

```bash
.venv/bin/python tools/run.py live my-v2 -- --uc 1,2,4 --rule-version v2 --eew-models v2
```

The registered runs in this report were made before the thresholds moved from job arguments into these files. I compared the old and the new program on the M7.1 hour with v1 and with v2: triggers, station health, candidates and predictions are identical.

**Switch and roll-back.** v1 and v2 have their own `run_id` and their own `rule_version` and `model_version` partitions, so neither overwrites the other. To switch, readers select `v2` instead of `v1`, and the v1 job is stopped once v2 has caught up. To roll back, they select `v1` again; no data has to be moved. I ran both versions side by side but did not practise a switch with real readers.

**Old Avro files.** `prediction_sigma` is nullable with default null. One `ALTER TABLE ... ADD COLUMNS` was enough. Avro fills the missing field with its default when it reads an old file, so nothing was rewritten. Hive over the live table, all live runs including three short demo runs:

| `model_version` | Rows | Rows with `prediction_sigma` |
|---|---|---|
| v1 | 47,646 | 0 |
| v2 | 52,582 | 52,582 |

![Screenshot 3](screenshots/03-v1-v2.png)

*Screenshot 3. Hive: v1 and v2 side by side. The first and third tables show `rec-live-2` and `v2-live` only.*

### 7.3 Experiment 6: provenance

`tools/run.py` starts a run, waits for it and writes one row to `experiment_runs`: commit, rule and model versions, source offsets, replay speed and offset, `L`, parallelism, arguments and times. A commit marked `+dirty` had uncommitted changes in `app/` or `tools/`. The registry was added during the project. The spike and the small fixture tests are therefore not in it. Other early runs that this report needs were repeated as registered runs, with the same results.

![Screenshot 4](screenshots/04-runs.png)

*Screenshot 4. Hive: the run registry, `experiment_runs`.*

## 8. Robustness experiments

### 8.1 Experiment 2: late data

6 July replayed with and without up to 5 s of random delay:

| Run | Jitter | `L` | `TRIGGER_ON` | Candidates | Too-late chunks |
|---|---|---|---|---|---|
| `late-j0-L1000` | 0 | 1 s | 42,431 | 4,114 | 0 |
| `late-j0-L5000` | 0 | 5 s | 42,431 | 4,114 | 0 |
| `late-j5-L1000` | 5 s | 1 s | 1,565 | 22 | 1,006,145 |
| `late-j5-L5000` | 5 s | 5 s | 42,431 | 4,114 | 0 |

If `L` is shorter than the real delay, detection does not get a little worse; it collapses. Losing a 2 s chunk leaves a gap longer than 1 s, and each such gap resets the detector for a 30 s warm-up, so most stations almost never leave warm-up. With enough lateness nothing is lost. The price is the 4 s of warning time shown in Section 6.4.

### 8.2 Experiment 4: fault tolerance

The M7.1 hour was replayed at 60x into a live job. The Flink worker was killed with `docker kill` at event time 03:24:45, five minutes after the M7.1, and then started again. `fault-bounded` processed the same topic without a failure. Hive compares the two:

| Rows | Killed run | Reference | Lost | Extra or duplicated |
|---|---|---|---|---|
| Triggers | 3,144 | 3,144 | 0 | 0 |
| Candidate steps | 689 | 689 | 0 | 0 |
| Magnitude estimates | 155 | 155 | 0 | 0 |
| Forecasts | 126,000 | 126,000 | 0 | 0 |

The killed run contains 60 alerts. The offline comparison is also identical in all six tables.

- **Recovery time:** 23.5 s from the kill to the first new output.
- **Guarantee:** exactly-once for state and for the files in HDFS. Kafka offsets, state and pending files belong to the same checkpoint (every 10 s), and files become visible only when a checkpoint completes. After the crash the job rereads from the last checkpoint.
- **Not covered:** the optional Kafka topics are at-least-once, so a live viewer can see a row twice. The test killed the worker, not the JobManager, Kafka or HDFS, which are single instances here.

![Screenshot 5](screenshots/05-fault.png)

*Screenshot 5. Hive: killed run against reference, nothing lost and nothing extra.*

### 8.3 Experiment 5: performance

**Throughput.** 14 days, all four use cases, 44.8 million chunks in 12 partitions, on mains power with a fresh worker for every run:

| Parallelism | Round a (`perf-a-*`) | Round b (`perf-b-*`) | Mean chunks per second | Speed-up |
|---|---|---|---|---|
| 1 | 221.6 s | 219.7 s | 203,000 | 1.0 |
| 2 | 160.1 s | 150.4 s | 288,000 | 1.4 |
| 4 | 156.9 s | 127.1 s | 315,000 | 1.6 |

At parallelism 4 the pipeline runs about 8,500 times faster than real time. Scaling is weak because association, matching and the sinks run at parallelism 1, and because Kafka, HDFS and Flink share one laptop. With two rounds, the difference between 2 and 4 is not reliable: the two rounds at 4 differ by 30 s. An earlier series on battery power varied from 123 to 369 s for the same setting and was discarded; its registered runs (`perf-p1`, `perf-p2`, `perf-p4`) remain in the registry.

**Latency at real speed** is in Section 6.4. Both windows and both values of `L` ran at the same time as four jobs with one slot each, so that the test took one hour instead of four. This load can only have made the latencies worse.

**Avro against Parquet.** The same rows from `rec-live-2` (Avro, deflate) and `rec-bounded` (Parquet, gzip):

| | Avro | Parquet |
|---|---|---|
| Station health, 806,400 rows | 3.14 MB | 1.10 MB |
| Triggers, 841,176 rows | 19.01 MB | 18.98 MB |
| Gap seconds per station, median of 5 queries | 3.04 s | 1.07 s |

Sizes are before replication, and the Parquet files also hold extra `TIMESTAMP` columns. Parquet compresses repetitive columns such as station health very well. Triggers are mostly unique ids and times, so the format hardly matters there. The query is two to three times faster because Parquet reads two columns instead of whole rows. The table shows one series; when I repeated it for the screenshot, the medians were 3.73 s and 1.73 s, so the advantage is stable but its exact size is not. Avro suits the live run: rows are appended one by one and the schema can grow.

![Screenshot 6](screenshots/06-formats.png)

*Screenshot 6. Hive: sizes in bytes before replication (third column) and the times of the repeated query.*

## 9. The hardest data problems

1. **Most chunks arrive split in two.** At 35 of 40 stations the sample times are a few milliseconds off the 2 s grid (8 ms in the records I inspected). The course helper cuts each 2 s window there into one chunk of 199 samples and one of a single sample. No sample is lost, but the topic holds 44.8 million chunks instead of about 24 million. I kept the reference format, so every message costs the pipeline almost twice.
2. **Partitions drifted days apart.** Stations are not spread evenly over the 12 partitions. On a backlog, light partitions ran far ahead and their data piled up in state until the worker ran out of memory. Watermark alignment now keeps all partitions within two hours of each other.
3. **Too many open files.** A fast run crosses hundreds of `dt` partitions between two checkpoints. Every open Parquet writer holds buffers, and every open HDFS file reserves a block. One live run failed this way. Idle files are now closed early and the HDFS block size is 16 MB.
4. **The end of a live stream.** The last chunks wait for time to pass, but no further data comes. A closing heartbeat 30 s after the end releases them.
5. **An overlap crashed the reference producer** on 15 July, where two chunks had the same time. A small wrapper fixes the comparison without changing the course package.
6. **Training on incomplete data.** My first forecast model was trained on a partial export and looked plausible. I discarded it, and training now stops unless every expected slot is present.

## 10. What another track would have done differently

- **Spark (Track A)** would have made training easier, with Python and MLlib in the same engine. But micro-batches add their interval to every alert, and one global watermark across the waveform and catalog inputs would make the slow catalog hold back the fast waveforms, or the reverse.
- **Kafka Streams (Track B)** needs no processing cluster, and standby replicas could recover faster than my 23.5 s. But it has no bounded mode and no HDFS writer. The Kappa comparison would have needed my own stop logic and an extra sink with its own exactly-once handling.

I did not build either, so this is reasoning from their documented behaviour, not a measurement.

## 11. Limits

- Everything runs on one machine. HDFS has one datanode and Kafka one broker, so the results say nothing about losing a disk or a machine.
- The output has the small-files problem. All runs together left 27,483 files in HDFS, with an average block of 31 KB, because files are split by day and closed early. This works at my data size; a long-running system would need regular compaction.
- The catalog's publication delays and revisions are simulated by the course package. Times to match describe that simulation, not real catalog operations.
- One earthquake usually raises several alerts, because distant stations form their own candidates. A real system would merge them.
- Magnitudes above 5 are not usable, and 2018 validation rests on only 29 events.
- Lead time says when an alert would exist, not that people would receive it, nor how strong the shaking would be.
- UC1 and UC2 use the reference methods. I report them as a baseline and did not tune them, apart from the v2 threshold.

## 12. Sources

- Waveforms, phase picks, catalog and station metadata: Southern California Earthquake Data Center, [doi:10.7909/C3WD3xH1](https://doi.org/10.7909/C3WD3xH1).
- Seismic network: Southern California Seismic Network, [doi:10.7914/SN/CI](https://doi.org/10.7914/SN/CI).
- Fault map: California Geological Survey, Fault Activity Map of California.
- Course package `course-assets-v1`: producers, helpers, fixtures, contract and scorer.

## Appendix: files behind the numbers

| What | Where |
|---|---|
| Scorer output per run | `results/<run_id>.json` |
| Training reports | `results/eew-training-v1.json`, `results/eew-training-v2.json` |
| Registered runs | `results/runs.jsonl`, Hive table `experiment_runs` |
| Hive queries and their output | `report/hive/` |
| Rules, models and schemas | `app/src/main/resources/` |
| Cluster and Hive DDL | `infra/` |
