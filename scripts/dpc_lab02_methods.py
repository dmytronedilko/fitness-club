#!/usr/bin/env python3
import importlib.util
import json
import math
from pathlib import Path
from random import Random

location=importlib.util.spec_from_file_location("integration",Path(__file__).resolve().parents[1]/"backend"/"integrate.py")
integration=importlib.util.module_from_spec(location)
location.loader.exec_module(integration)
parameters=dict(a=0,b=11,n=16384,workers=4,method="midpoint",order="forward",mode="local",A=8,B=24)
comparisons=[]
for size in (parameters["n"],parameters["n"]*2):
    for order in ("forward","pairwise","compensated"):
        for schedule in ("static","dynamic"):
            result=integration.integrate(parameters|dict(n=size,order=order,schedule=schedule))
            assert result["error"]<1e-6
            comparisons.append(dict(n=size,order=order,schedule=schedule,**result))

small=integration.integrate(parameters|dict(n=64))
large=integration.integrate(parameters|dict(n=128))
richardson=(4*large["value"]-small["value"])/3
assert abs(richardson-large["reference"])<large["error"]

rng=Random(2606)
n=100000
registrations=20
show_probability=.85
counts=[sum(rng.random()<show_probability for _ in range(registrations)) for trial in range(n)]
mean=sum(counts)/n
analytic=registrations*show_probability
stderr=math.sqrt(registrations*show_probability*(1-show_probability)/n)
assert abs(mean-analytic)<5*stderr
print(json.dumps(dict(process_runs=comparisons,richardson_value=richardson,richardson_reference=large["reference"],
                      attendance={"seed":2606,"trials":n,"mean":mean,"expected":analytic,"stderr":stderr}),indent=2))
