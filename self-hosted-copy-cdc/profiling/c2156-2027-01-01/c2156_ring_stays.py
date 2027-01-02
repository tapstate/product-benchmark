"""Where a run's single-event reloads come from: the batches appended while the replay reader is inside the hot ring
(sequence gap <= 1024, the ring capacity) cause none, the batches appended while it is outside cause the reloads.
Reads a run's bench-lines.txt: SRS_SEQUENCE_GAP (ring tail and reader gap, once a second; appends = tail delta / 32)
and the cumulative SRS_LOAD_COMMANDS loads. Each one-second interval counts as inside when the gap at its start is
<= 1024. Intervals start at the first sample that shows a tail move; the interval ending there spans the timed
server's start without samples (about 200 s) and is left out. Seconds count from that sample and split at SPLIT_S.
A batched durable read shows up as the gap dropping by more than 1500 within one interval from above 1024. For each
one that lands inside the ring it prints how long the reader stays: until the gap is above 1024 for 5 samples in a row,
or to the last sample when that never happens (the catch-up at the end of a replay).
usage: python3 c2156_ring_stays.py BENCH_LINES [SPLIT_S=130]"""
import sys

RING = 1024
DROP = 1500
LEAVE_SAMPLES = 5

path = sys.argv[1]
split_s = float(sys.argv[2]) if len(sys.argv) > 2 else 130.0
samples, loads = [], 0
for line in open(path):
    kind, fields = line.split()[0], dict(x.split("=", 1) for x in line.split()[1:])
    if kind == "SRS_SEQUENCE_GAP":
        samples.append((int(fields["atMs"]), int(fields["tail"]), int(fields["gap"])))
    elif kind == "SRS_LOAD_COMMANDS":
        loads = int(fields["loads"])
first = next(i for i, (_, tail, _) in enumerate(samples) if tail > samples[0][1])
t0 = samples[first][0]
seconds = lambda ms: (ms - t0) / 1000

inside, outside = [0.0, 0.0], 0.0
run = samples[first:]
for (a, tail_a, gap_a), (_, tail_b, _) in zip(run, run[1:]):
    appends = (tail_b - tail_a) / 32
    if gap_a > RING:
        outside += appends
    else:
        inside[seconds(a) >= split_s] += appends
print(f"appends inside the ring: before {split_s:.0f} s {inside[0]:.0f}, after {inside[1]:.0f}; outside {outside:.0f}")
print(f"reloads {loads}; reloads per outside batch {loads / outside:.3f}")

reads = [i for i in range(1, len(run)) if run[i - 1][2] > RING and run[i - 1][2] - run[i][2] > DROP]
landed = [i for i in reads if run[i][2] <= RING]
lands = sorted(run[i][2] for i in reads)
print(f"batched reads {len(reads)}; landing gap p25/p50/p75 {lands[len(lands) // 4]}/{lands[len(lands) // 2]}/"
      f"{lands[3 * len(lands) // 4]}; landing inside the ring {len(landed)}")
for i in landed:
    left = next((j for j in range(i, len(run) - LEAVE_SAMPLES + 1)
                 if all(gap > RING for _, _, gap in run[j:j + LEAVE_SAMPLES])), None)
    j = len(run) - 1 if left is None else left
    print(f"  at {seconds(run[i][0]):.0f} s: gap {run[i - 1][2]} -> {run[i][2]}, "
          f"inside {(run[j][0] - run[i][0]) / 1000:.0f} s{' to the end of the samples' if left is None else ''}, "
          f"{(run[j][1] - run[i][1]) / 32:.0f} appends")
