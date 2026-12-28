"""Compiles the UC1 core and compares it with the course ordering fixtures (triggers and counters)."""
import json
import os
import subprocess
import sys

R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
J = os.environ.get("JAVA_HOME", "/usr/lib/jvm/java-21-openjdk") + "/bin/"
H = f"{R}/course-assets-v1/seismohelpers/java/src/edu/hpdp/seismo"
M, T = f"{R}/app/src/main/java/edu/hpdp/pulse/uc1", f"{R}/app/src/test/java/edu/hpdp/pulse/uc1"
OUT = f"{R}/build-out/uc1"
subprocess.run([J + "javac", "-d", OUT, f"{H}/Dsp.java", f"{M}/Uc1Config.java", f"{M}/ChannelDetector.java",
                f"{T}/OrderingFixturesCheck.java"], check=True)
res = subprocess.run([J + "java", "-cp", OUT, "edu.hpdp.pulse.uc1.OrderingFixturesCheck",
                      f"{R}/course-assets-v1/fixtures"], check=True, capture_output=True, text=True).stdout
exp = json.load(open(f"{R}/course-assets-v1/fixtures/ordering_expected.json"))["cases"]
bad = n = 0
for line in res.splitlines():
    name, l, mode, trig, dup, late, resets = line.split("|")
    e = exp[name][l]
    want = [",".join(f"{t['kind']}@{t['time_ms']}" for t in e["triggers"]), str(e["duplicates"]), str(e["too_late"]), str(e["resets"])]
    ok = want == [trig, dup, late, resets]
    n += 1
    bad += not ok
    print("PASS" if ok else "FAIL", name, l, mode, f"triggers={len(e['triggers'])} dup={dup} late={late} resets={resets}")
    if not ok:
        print("   want", want, "\n   got ", [trig, dup, late, resets])
print(f"{n - bad}/{n} passed")
sys.exit(bool(bad) or n != 20)
