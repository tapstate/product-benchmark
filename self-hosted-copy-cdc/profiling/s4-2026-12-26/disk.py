"""Disk utilisation from st.sh disk.txt over the replay, per 20 s window. usage: python3 disk.py RUN_DIR ROLE"""
import json, os, sys
R, role = sys.argv[1], sys.argv[2]
L = os.path.basename(R.rstrip("/")).split("---")[1]
s = json.load(open(f"{R}/{L}/summary.json")); A, Z = s["startEpochMs"], s["matchEpochMs"]
snaps, t = [], None
for l in open(f"{R}/nodes/{role}/probe/{L}/disk.txt"):
    p = l.split()
    if p[0] == "t": t = int(p[1]); snaps.append((t, {})); continue
    if len(p) >= 14 and not p[2].startswith(("loop", "ram")) and p[2][-1].isalpha() or (len(p) >= 14 and p[2].startswith("nvme") and "p" not in p[2][4:]):
        snaps[-1][1][p[2]] = [int(x) for x in p[3:14]]
snaps = [x for x in snaps if A - 1000 <= x[0] <= Z + 1000]
devs = [d for d in snaps[-1][1] if snaps[-1][1][d][4] - snaps[0][1][d][4] > 0]
for d in devs:
    print(f"{role} {d}: win_s writes/s MB_w/s avg_w_ms util%")
    i = 0
    while i < len(snaps) - 1:
        j = min(i + 20, len(snaps) - 1); a, b = snaps[i], snaps[j]; dt = (b[0] - a[0]) / 1000
        dw = b[1][d][4] - a[1][d][4]
        print(f"  {(a[0] - A) / 1000:5.0f} {dw / dt:8.0f} {(b[1][d][6] - a[1][d][6]) * 512 / 1e6 / dt:7.1f} {(b[1][d][7] - a[1][d][7]) / max(dw, 1):6.2f} {(b[1][d][9] - a[1][d][9]) / 10 / dt:6.0f}")
        i = j
