"""Builds report/report.pdf from report/report.md. usage: python report/pdf/build.py   (needs: pip install weasyprint markdown)"""
import re
from pathlib import Path
import markdown
from weasyprint import HTML
here = Path(__file__).resolve().parent; report = here.parent
md = (report / "report.md").read_text()
md = md[md.index("## 1. Summary"):]                       # title and author are on the cover
md, n = re.subn(r"```mermaid\n.*?```", "![Architecture](figures/architecture.svg)\n\n*Deployment and data flow. Dashed: checkpoints and optional topics.*", md, flags=re.S)
assert n == 1
body = markdown.markdown(md, extensions=["tables", "fenced_code", "sane_lists"])
body = re.sub(r'<p>(<img[^>]*>)</p>(?:\s*<p><em>(.*?)</em></p>)?', lambda m: f'<figure>{m[1]}' + (f'<figcaption>{m[2]}</figcaption>' if m[2] else "") + '</figure>', body, flags=re.S)
body = re.sub(r'<img alt="Screenshot', '<img class="shot" alt="Screenshot', body)
def table(m):                                              # class c<n>: number of columns
    cols = m[0].count("<th>") + m[0].count("<th ")
    return m[0].replace("<table>", f'<table class="c{cols}">', 1)
body = re.sub(r"<table>.*?</table>", table, body, flags=re.S)
body = re.sub(r"<p>((?:(?!</p>).)*:(?:</strong>)?)</p>(\s*<table)", r'<p class="lead">\1</p>\2', body, flags=re.S)   # keep a table with its lead-in
CSS = """
@font-face { font-family: Franklin; src: url(pdf/fonts/LibreFranklin.ttf); font-weight: 100 900 }
@font-face { font-family: Franklin; src: url(pdf/fonts/LibreFranklin-Italic.ttf); font-weight: 100 900; font-style: italic }
@page { size: A4; margin: 24mm 20mm 21mm 20mm;
  background: url(pdf/page.svg) -20mm -24mm / 210mm 297mm no-repeat;
  @top-left-corner { content: counter(page); color: #fff; font: bold 12pt 'Liberation Sans'; text-align: right; vertical-align: top; padding: 5.6mm 0 0 0 }
  @bottom-center { content: 'VOLKAN SUNGAR 05220000285'; color: #fff; font: 11.5pt 'Liberation Sans'; vertical-align: bottom; padding-bottom: 4.2mm; white-space: nowrap } }
@page cover { margin: 0; background: #00102b; @top-left-corner { content: none } @bottom-center { content: none } }
html { font: 10.5pt/1.38 'Liberation Sans', Arial, sans-serif; color: #111 }
body { margin: 0 }
.cover { page: cover; position: relative; width: 210mm; height: 297mm; overflow: hidden; break-after: page; color: #fff; font-family: Franklin }
.cover .photo { position: absolute; left: 0; top: 0; width: 210mm; height: 297mm; object-fit: cover }
.cover .panel { position: absolute; left: 0; top: 57mm; width: 187.5mm; height: 167mm; background: #00205b }
.cover .panel > * { position: absolute; left: 20.5mm; margin: 0 }
.cover .t { top: 15mm; font-size: 43pt; line-height: 1.14; font-weight: 500 }
.cover .bar { left: 17.5mm; top: 58.5mm; width: 22mm; height: 2mm; background: #fff }
.cover .s { top: 65mm; font-size: 28pt; line-height: 1.22; font-weight: 500 }
.cover .k { top: 104mm; font: 13pt 'Liberation Sans' }
.cover .n { top: 135mm; font-size: 18pt; font-weight: 500 }
.cover .i { top: 150mm; font: 11.5pt 'Liberation Sans' }
.cover .d { left: 96mm; top: 142mm; font: 11.5pt 'Liberation Sans' }
.cover .logo { position: absolute; left: 14mm; top: 236mm; width: 32mm }
h1 { font: 500 21pt/1.2 Franklin; text-align: center; margin: 0 0 7mm }
h2 { font: 500 18pt/1.2 Franklin; text-align: center; text-transform: uppercase; margin: 10mm 0 4mm; break-after: avoid }
h3 { font: 500 14pt/1.25 Franklin; margin: 7mm 0 2.5mm; color: #00205b; break-after: avoid }
p { margin: 0 0 3mm; orphans: 3; widows: 3 }
.lead { break-after: avoid }
ul, ol { margin: 0 0 3mm; padding-left: 6mm } li { margin-bottom: 1.4mm }
a { color: #00205b }
code { font: .88em 'Liberation Mono', monospace; overflow-wrap: anywhere }
pre { background: #e6e7e9; border: .3mm solid #222; padding: 2mm 2.5mm; margin: 0 0 4mm; white-space: pre-wrap; font-size: 9pt; line-height: 1.35; box-decoration-break: clone }
pre code { font-size: 8pt; overflow-wrap: break-word }
table { border-collapse: collapse; width: 100%; margin: 1mm 0 4.5mm; font-size: 9.2pt; line-height: 1.3; break-inside: avoid }
th { background: #00205b; color: #fff; text-align: left; font-weight: bold } th code { color: #fff }
th, td { padding: 1.3mm 2mm; border: .2mm solid #b9c0cc; vertical-align: top }
tr:nth-child(even) td { background: #f3f5f9 }
figure { margin: 2mm 0 5mm; text-align: center; break-inside: avoid }
figure img { max-width: 100%; max-height: 95mm }
figure img.shot { max-height: 74mm; max-width: 88% }
figcaption { font-size: 9pt; color: #333; margin-top: 1.5mm; font-style: italic }
"""
cover = """<section class="cover"><img class="photo" src="pdf/cover.jpg"><div class="panel">
<p class="t">SEISMIC<br>PULSE</p><div class="bar"></div><p class="s">HIGH PERFORMANCE<br>DATA PROCESSING COURSE</p>
<p class="k">Term Project Report · Track C: Apache Flink</p><p class="n">Volkan Sungar</p><p class="i">05220000285</p><p class="d">December 2026</p></div>
<img class="logo" src="pdf/logo.png"></section>"""
html = f"""<html lang="en"><head><meta charset="utf-8"><title>Seismic Pulse: Term Project Report</title><meta name="author" content="Volkan Sungar"><style>{CSS}</style></head>
<body>{cover}<h1>SEISMIC PULSE: TERM PROJECT REPORT</h1>{body}</body></html>"""
HTML(string=html, base_url=str(report) + "/").write_pdf(report / "report.pdf")
print("wrote", report / "report.pdf")
