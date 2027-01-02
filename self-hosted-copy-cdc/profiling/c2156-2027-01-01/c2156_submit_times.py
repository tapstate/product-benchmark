"""Job submit times of the timed server JVM from a run's server.log.gz (rig/run-copy.sh keeps the container's full
output across its JVMs, so only lines after the last "Tapstate application is ready" belong to the timed one).
Prints JSON: the ready time, then per Jet job in submit order its name, the "Starting job ... based on submit request"
time and the "Start executing job '<name>'" time, and each job's start relative to the first job's start in seconds.
Exits 1 when the log has no ready line or no job was submitted after it.
  python3 -I c2156_submit_times.py <run dir>/server.log.gz
"""
import gzip
import json
import re
import sys
from datetime import datetime

TIME = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+Z)")
SUBMIT = re.compile(r"Starting job (\S+) based on submit request")
EXECUTE = re.compile(r"Start executing job '([^']+)', execution (\S+?),")


def parse(lines):
    ready = None
    for i, line in enumerate(lines):
        if "Tapstate application is ready" in line:
            ready = i
    if ready is None:
        raise ValueError("no 'Tapstate application is ready' line")
    jobs, pending = [], None
    for line in lines[ready:]:
        t = TIME.match(line)
        if not t:
            continue
        if m := SUBMIT.search(line):
            pending = {"jobId": m.group(1), "submitAt": t.group(1)}
        elif (m := EXECUTE.search(line)) and pending is not None:
            jobs.append({"name": m.group(1), **pending, "executeAt": t.group(1)})
            pending = None
    if not jobs:
        raise ValueError("no job was submitted after the last ready line")
    at = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    first = at(jobs[0]["submitAt"])
    for j in jobs:
        j["afterFirstSubmitS"] = round(at(j["submitAt"]) - first, 3)
    return {"readyAt": TIME.match(lines[ready]).group(1), "jobs": jobs}


def main():
    if len(sys.argv) != 2:
        sys.exit("usage: c2156_submit_times.py <server.log.gz>")
    with gzip.open(sys.argv[1], "rt", errors="replace") as f:
        lines = f.read().splitlines()
    try:
        print(json.dumps(parse(lines), indent=2))
    except ValueError as e:
        sys.exit(f"c2156_submit_times: {e}")


if __name__ == "__main__":
    main()
