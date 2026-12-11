import json
import itertools
import math
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


def apply_visit(entry_id):
    time.sleep((100 + sum(entry_id.encode()) % 301) / 1000)
    request = Request("http://api:8080/internal/effects/" + entry_id, data=b"{}", method="POST",
                      headers={"Authorization": "Bearer " + os.environ["SERVICE_TOKEN"],
                               "Content-Type": "application/json"})
    with urlopen(request, timeout=10) as reply:
        result = json.load(reply)
    if os.getenv("FAULTS") == "on":
        try:
            os.unlink("/faults/after_effect_before_ack")
        except FileNotFoundError:
            pass
        else:
            print(json.dumps(dict(event="fault.hit", name="after_effect_before_ack", entry_id=entry_id)), flush=True)
            os._exit(87)
    return result



visit = ray.remote(max_retries=3)(apply_visit)


@ray.remote(max_restarts=3, max_task_retries=3, num_cpus=0.5)
class EntryActor:
    def handle(self, entry_id):
        return apply_visit(entry_id)


@ray.remote(max_retries=3)
def integrate_shard(first, last, params):
    from integrate import numeric_partial
    value = numeric_partial(first,last,params["a"],(params["b"]-params["a"])/params["n"],
                            params["n"],params["method"],params["B"],params["A"],params["order"])
    return value, str(ray.get_runtime_context().get_node_id())


def integrate_cluster(params):
    from integrate import reduce_terms
    count = params["n"] + (params["method"]!="midpoint")
    workers = params["workers"]
    nodes = [node["NodeID"] for node in ray.nodes() if node["Alive"] and node["Resources"].get("CPU",0)>0]
    if not nodes:
        raise RuntimeError("No active compute nodes")
    started = time.perf_counter()
    refs = [
        integrate_shard.options(scheduling_strategy=NodeAffinitySchedulingStrategy(nodes[i%len(nodes)], soft=True))
        .remote(count*i//workers,count*(i+1)//workers,params)
        for i in range(workers)
    ]
    try:
        results = ray.get(refs, timeout=55)
    except ray.exceptions.GetTimeoutError:
        for ref in refs:
            ray.cancel(ref, force=True)
        raise
    parts=[value for value,node in results]
    if params["order"]=="reverse":
        parts.reverse()
    value=reduce_terms(parts,params["order"])
    a,b,A,B=(params[key] for key in ("a","b","A","B"))
    reference=(A+B/2)*(b-a)-(4*B/math.pi)*(math.sin(math.pi*b/8)-math.sin(math.pi*a/8))
    return dict(value=value,reference=reference,error=abs(value-reference),workers=workers,mode="local",
                engine="ray",method=params["method"],time_ms=(time.perf_counter()-started)*1000,
                nodes=sorted(set(node for part,node in results)))


actors=None

class Driver(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path!="/health":
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Length","0")
        self.end_headers()

    def do_POST(self):
        if self.path not in ("/task","/compute"):
            self.send_error(404)
            return
        try:
            size = int(self.headers["Content-Length"])
            if not 0 < size <= 1024:
                self.send_error(413)
                return
            item=json.loads(self.rfile.read(size))
            if self.path=="/compute":
                result=integrate_cluster(item)
            else:
                use_actor=os.getenv("RAY_ENTRY_MODEL")=="actor"
                ref=next(actors).handle.remote(item["entry_id"]) if use_actor else visit.remote(item["entry_id"])
                try:
                    result=ray.get(ref,timeout=39)
                except ray.exceptions.GetTimeoutError:
                    ray.cancel(ref,force=not use_actor)
                    raise
        except Exception as error:
            print(type(error).__name__, str(error), flush=True)
            self.send_error(503)
            return
        payload = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    ray.init(address="ray-head:6379", log_to_driver=True)
    if os.getenv("RAY_ENTRY_MODEL")=="actor":
        actors=itertools.cycle([EntryActor.remote() for _ in range(4)])
    ThreadingHTTPServer(("0.0.0.0", 8090), Driver).serve_forever()
