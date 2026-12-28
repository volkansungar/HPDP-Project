# course-assets-v1 — Seismic Pulse term project

Everything every group uses as fixed input. Verify the download first:
`shasum -a 256 -c SHA256SUMS` (inside this folder) must report OK for every file.

| Path | What it is | Used by |
|---|---|---|
| `data/stations.csv` | 40 CI HHZ stations near Ridgecrest: SEED id, coordinates, sensitivity (counts per m/s), distance to the M7.1, `dev_tier` | producer, UC2, UC4 |
| `data/manifest.csv` | one row per station and UTC day (4–17 July 2019): S3 key, status (`complete`, `gaps`, `overlaps`, `gaps+overlaps`, `missing`), gap and overlap seconds | waveform producer, health checks |
| `data/catalog_feed.csv` (+ `catalog_feed.VERSION`) | simulated publication history of the SCEDC catalog 2000 → 2020-01-15, plus 6-hourly slot ticks | catalog producer, UC2–UC4 |
| `data/picks_2019-07-04_17.csv` | P and S picks of the project stations (ground truth for UC1, never a feature) | scorer, UC4 training check |
| `data/training_windows/` | 70 s windows (P − 60 s … P + 10 s) for M ≥ 2.5 events within 100 km of Ridgecrest, 2010–2018; `index.csv` lists them | UC4 training |
| `data/stations_by_year.csv` | which project stations existed in each year 2010–2018 | UC4 training |
| `data/regions.geojson`, `faults.geojson`, `cities.csv` | 140 cells of 0.5° with `fault_km`; CGS Quaternary faults; 8 cities | UC3, UC4 |
| `producers/` | reference producers for `seis.waveform.chunks` and `seis.catalog.feed` (message formats in each file's header) | everyone |
| `seismohelpers/` | Python and Java helpers: chunking, band-pass, recursive STA/LTA, counts → m/s, Pd/τc, distance, STP parser | UC1, UC4 |
| `test_vectors/` | shared numeric vectors; your own port of a helper must reproduce them | Track checks |
| `fixtures/` | ordering fixtures (5 arrival orders, expected triggers for L = 1 s and 5 s) and catalog revision fixtures | acceptance checks |
| `contract/` | Avro schemas and Hive DDL of the six contract tables | all tracks |
| `scorer/` | the course scorer (`python scorer/scorer.py --help`) and its self-test | official metrics |
| `docker/` | Kafka 4.1 (KRaft), HDFS 3.4, Hive 4.0.1; add your engine | cluster |
| `build/` | the scripts that produced `data/` and `fixtures/` from the public sources (for provenance; you do not need to run them) | — |

## Quick start
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install "obspy>=1.4" fastavro pyarrow confluent-kafka pytest
python -m pytest -q seismohelpers/python/tests          # helpers
python scorer/test_scorer.py                              # scorer self-test
docker compose -f docker/docker-compose.yml up -d         # Kafka :9092, HDFS :9870/:8020, HiveServer2 :10000
# Dev tier, one hour around the M7.1, 60x real time:
python producers/waveform_producer.py --stations dev --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z --speed 60
```
Run both producers with the same `--wall-zero` (epoch ms) to keep the two topics in step; each producer appends its `replay_offset_ms` to `replay_log.jsonl`.

## Scoring your run
Export the contract tables from HDFS (`hdfs dfs -get /seismic export/`), then
```bash
python scorer/scorer.py --export export --assets data --run-id <run_id> --uc 1,2,3,4 \
    --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z
```
The scorer judges results, not methods. Its output (JSON) goes into your report next to each acceptance check.

## Sources and licences
Waveforms, picks, catalog and station metadata: SCEDC (doi:10.7909/C3WD3xH1), network CI (doi:10.7914/SN/CI), via the AWS Open Data bucket `s3://scedc-pds`. Faults: California Geological Survey, Fault Activity Map of California. The catalog *publication delays and revisions* are simulated (seed and rules in `build/build_catalog_feed.py`); final values are the real catalog values.
