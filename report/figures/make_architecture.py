"""Draws architecture.svg, the PDF version of the Mermaid diagram in report.md. usage: python make_architecture.py"""
from pathlib import Path
NAVY, INK, SOFT = "#00205b", "#1a1a1a", "#eef2f8"
o = []
def box(x, y, w, h, lines, fill="#fff"):
    o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="5" fill="{fill}" stroke="{NAVY}" stroke-width="1.4"/>')
    y0 = y + h / 2 - (len(lines) - 1) * 8.5 + 5
    for i, l in enumerate(lines):
        o.append(f'<text x="{x + w / 2}" y="{y0 + i * 17}" text-anchor="middle" font-size="14" font-weight="{"bold" if i == 0 else "normal"}" fill="{INK}">{l}</text>')
def group(x, y, w, h, title):
    o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="7" fill="{SOFT}" stroke="#9fb0cc"/>')
    o.append(f'<text x="{x + w / 2}" y="{y + 20}" text-anchor="middle" font-size="14.5" font-weight="bold" fill="{NAVY}">{title}</text>')
def line(pts, dash=False, label=None, at=None):
    d = " ".join(f"{a},{b}" for a, b in pts)
    o.append(f'<polyline points="{d}" fill="none" stroke="#444" stroke-width="1.5"{" stroke-dasharray=\"5 4\"" if dash else ""}/>')
    (x0, y0), (x1, y1) = pts[-2:]
    dx, dy = (x1 > x0) - (x1 < x0), (y1 > y0) - (y1 < y0)
    b = (x1 - 9 * dx, y1 - 9 * dy)
    o.append(f'<polygon points="{x1},{y1} {b[0] - 4.5 * dy},{b[1] - 4.5 * dx} {b[0] + 4.5 * dy},{b[1] + 4.5 * dx}" fill="#444"/>')
    if label:
        o.append(f'<text x="{at[0]}" y="{at[1]}" text-anchor="middle" font-size="13" font-style="italic" fill="#333">{label}</text>')
group(5, 10, 150, 330, "Producers")
group(185, 10, 180, 330, "Kafka 4.1 (KRaft)")
group(400, 10, 290, 330, "Flink 2.2")
group(755, 10, 125, 330, "HDFS 3.4")
o.append(f'<text x="545" y="46" text-anchor="middle" font-size="13" fill="{INK}">1 JobManager, 1 TaskManager, 4 slots</text>')
box(15, 60, 130, 62, ["Waveforms", "miniSEED to", "2 s chunks"])
box(15, 165, 130, 62, ["Catalog", "publications", "and slot ticks"])
box(195, 60, 160, 62, ["Waveform chunks", "seis.waveform.chunks", "12 partitions"])
box(195, 165, 160, 62, ["Catalog feed", "seis.catalog.feed"])
box(195, 262, 160, 68, ["Derived (optional)", "triggers, candidates,", "predictions"])
box(412, 60, 120, 62, ["UC1", "triggers, keyed", "by station"])
box(560, 60, 120, 62, ["UC4", "magnitude", "and alert"])
box(560, 165, 120, 62, ["UC2", "association", "and matching"])
box(412, 240, 120, 62, ["UC3", "profiles and", "forecasts"])
box(765, 60, 105, 62, ["Live", "Avro"])
box(765, 150, 105, 62, ["Bounded", "Parquet"])
box(765, 262, 105, 48, ["Checkpoints"])
box(915, 75, 120, 62, ["Hive 4", "external tables"])
box(915, 220, 120, 62, ["Python", "model training"])
line([(145, 91), (195, 91)]); line([(145, 196), (195, 196)])
line([(355, 91), (412, 91)]); line([(532, 91), (560, 91)])
line([(355, 196), (560, 196)])
line([(383, 196), (383, 271), (412, 271)])
line([(546, 91), (546, 180), (560, 180)])
line([(620, 165), (620, 122)])
line([(690, 91), (765, 91)], label="live", at=(722, 84))
line([(690, 181), (765, 181)], label="bounded", at=(722, 174))
line([(690, 286), (765, 286)], True)
line([(400, 318), (355, 318)], True)
line([(870, 91), (915, 91)])
line([(870, 170), (893, 170), (893, 121), (915, 121)])
line([(870, 192), (893, 192), (893, 251), (915, 251)])
line([(975, 282), (975, 368), (545, 368), (545, 340)], label="model JSON", at=(760, 361))
svg = f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1042 378" font-family="Liberation Sans, Arial, sans-serif">{"".join(o)}</svg>'
Path(__file__).with_name("architecture.svg").write_text(svg)
