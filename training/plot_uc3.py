"""UC3 figures: 10-bin calibration for 2019 and the Ridgecrest cell for 4-17 July 2019. usage: plot_uc3.py EXPORT RUN_ID"""
import glob, json, sys, datetime as dt
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt, matplotlib.dates as md
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
ex, run = sys.argv[1:]
BLUE, GREY, RED = "#2a6fbb", "#8a8a8a", "#c0392b"
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
bins = json.load(open(f"results/{run}.json"))["uc3"]["v1/2019"]["calibration"]
f, a = plt.subplots(figsize=(5.4, 5))
a.plot([0, 1], [0, 1], color=GREY, lw=1, ls="--", label="perfect calibration")
a.plot([b["mean_forecast"] for b in bins if b["n"]], [b["observed"] for b in bins if b["n"]], "o-", color=BLUE, label="forecast_m3_7d v1")
for b in bins:
    if b["n"]: a.annotate(f"n={b['n']:,}", (b["mean_forecast"], b["observed"]), xytext=(7, -11), textcoords="offset points", fontsize=7, color="#555")
a.set(xlabel="mean forecast probability", ylabel="observed frequency", title="Calibration, all 2019 slots", xlim=(0, 1.08), ylim=(0, 1.05)); a.legend(frameon=False)
f.tight_layout(); f.savefig("results/uc3-calibration-2019.png", dpi=150)
d = pa.concat_tables([pq.ParquetFile(x).read() for x in glob.glob(f"{ex}/bounded/predictions_avro/**/{run}-*.parquet", recursive=True)])
d = d.filter(pc.equal(d["entity_id"], "35.5_-118.0")).to_pylist()
r = sorted((x for x in d if dt.datetime(2019, 7, 4, tzinfo=dt.timezone.utc) <= x["event_ts"] < dt.datetime(2019, 7, 18, tzinfo=dt.timezone.utc)), key=lambda x: x["event_ts"])
f, a = plt.subplots(figsize=(8.5, 3.8)); t = [x["event_ts"] for x in r]
a.step(t, [x["prediction"] for x in r], where="post", color=BLUE, label="forecast"); a.plot(t, [x["baseline"] for x in r], color=GREY, ls="--", label="base rate")
for w, n in ((dt.datetime(2019, 7, 4, 17, 33, 49, tzinfo=dt.timezone.utc), "M6.4"), (dt.datetime(2019, 7, 6, 3, 19, 53, tzinfo=dt.timezone.utc), "M7.1")):
    a.axvline(w, color=RED, lw=1); a.text(w, 1.03, n, color=RED, ha="center")
    p = [x for x in r if x["event_ts"] <= w][-1]
    print(n, "last slot before:", p["event_ts"], "P =", round(p["prediction"], 4), "base", round(p["baseline"], 4), {k: round(v, 2) for k, v in p["features"]})
a.set(ylim=(0, 1.0), ylabel="P(M ≥ 3 within 7 days)", xlabel="July 2019 (UTC)"); a.xaxis.set_major_formatter(md.DateFormatter("%d")); a.xaxis.set_major_locator(md.DayLocator())
a.legend(frameon=False, loc="lower right"); a.set_title("Ridgecrest cell 35.5_-118.0", loc="left", pad=16)
f.tight_layout(); f.savefig("results/uc3-ridgecrest.png", dpi=150)
