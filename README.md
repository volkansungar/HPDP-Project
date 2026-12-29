# Seismic Pulse: term project submission

Volkan Sungar, 05220000285 · Track C (Apache Flink 2.2.2, Java 21)

**Start with [report/report.pdf](report/report.pdf)** (Markdown source: `report/report.md`). Section 5 explains how to run everything.

| Folder | Contents |
|---|---|
| `app/` | The Flink job (UC1 to UC4, live and bounded), with rule files (`rules/`), Avro schemas and model JSON files under `app/src/main/resources/` |
| `training/` | Training of the forecast and magnitude models |
| `tools/` | Launchers, loaders, scoring, comparison, fault test and demo |
| `infra/` | Cluster setup and Hive DDL (the loaders in `tools/` create the Kafka topics) |
| `course-assets-v1/` | Course package, unchanged: producers, helpers, fixtures, contract and scorer |
| `results/` | Scorer output per run and the run registry (`runs.jsonl`) |
| `report/` | Report, figures, Hive queries with their output, and screenshots |

**Not included:** `course-assets-v1/data/` (the course data, over 100 MB). Copy that folder from the original course package before following Section 5. The build (`cd app && mvn package`) does not need it.
