#!/usr/bin/env python3
"""Run the C06 process benchmark, accuracy study, and controlled lost update."""
import argparse
import importlib.util
import itertools
import json
import platform
import re
import statistics
import subprocess
import sys
from pathlib import Path

module = Path(__file__).resolve().parents[1] / "backend" / "integrate.py"
spec = importlib.util.spec_from_file_location("integrate", module)
integrate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(integrate)
parser = argparse.ArgumentParser()
parser.add_argument("--n", type=int, default=12_000_000)
parser.add_argument("--runs", type=int, default=3)
args = parser.parse_args()

try:
    cores = int(subprocess.check_output(["sysctl", "-n", "hw.physicalcpu"], text=True, stderr=subprocess.DEVNULL))
except (OSError, subprocess.CalledProcessError):
    try:
        data = subprocess.check_output(["lscpu", "-p=CORE,SOCKET"], text=True)
        cores = len({row for row in data.splitlines() if not row.startswith("#")})
    except (OSError, subprocess.CalledProcessError):
        try:
            hardware = subprocess.check_output(["system_profiler","SPHardwareDataType"], text=True, stderr=subprocess.DEVNULL)
            match = re.search(r"Total Number of Cores:\s*(\d+)",hardware)
            cores = int(match[1]) if match else None
        except (OSError, subprocess.CalledProcessError):
            cores = None

def sample(**overrides):
    return integrate.integrate(dict(a=0,b=16,n=args.n,workers=1,method="midpoint",
                                    order="forward",mode="local",A=8,B=24)|overrides)

result = dict(environment=dict(machine=platform.machine(),system=platform.system(),
                              python=platform.python_version(),physical_cores=cores),
              n=args.n, runs=args.runs,
              time_scope="process creation, local sum, join and reduction; excludes Python interpreter start")
samples = {workers:[] for workers in (1,2,4)}
for _, workers in itertools.product(range(args.runs), samples):
    output = sample(workers=workers)
    assert output["error"] <= 1e-5
    samples[workers].append(output["time_ms"])
base = statistics.median(samples[1])
result["timings"] = [dict(workers=workers,samples_ms=times,median_ms=statistics.median(times),
                          range_ms=max(times)-min(times),speedup=base/statistics.median(times),
                          efficiency=base/statistics.median(times)/workers) for workers,times in samples.items()]
result["shared"] = [sample(n=250_000,workers=4,mode=mode) for mode in ("race","locked","local")]
assert result["shared"][0]["error"] > 1 and all(case["error"] < 1e-6 for case in result["shared"][1:])
result["accuracy"] = [sample(b=11,n=n,workers=2) for n in (256,512)]
result["summation"] = [sample(n=args.n,workers=2,order="compensated") for _ in range(args.runs)]
print(json.dumps(result, indent=2))
