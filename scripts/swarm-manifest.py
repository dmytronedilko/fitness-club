#!/usr/bin/env python3
"""Convert the resolved Compose configuration to a multi-host Swarm stack."""
import argparse
import json
from pathlib import Path


def manifest(compose, image_prefix, version, tiers, shared):
    output={"version":"3.8","services":{},"volumes":{key:{} for key in compose["volumes"]},
            "networks":{"default":{"driver":"overlay","attachable":True}}}
    services=compose["services"]
    infrastructure={"postgres","etcd","kafka"}
    selected=infrastructure if tiers=="infrastructure" else services.keys()-{"migrate","topics"}
    for name in sorted(selected):
        service=dict(services[name])
        for local in ("build","depends_on","restart","profiles","container_name","pull_policy","shm_size","platform"):
            service.pop(local,None)
        image=service.get("image")
        if image in ("fitness-club-node:local","fitness-club-spark:local"):
            service["image"]=f"{image_prefix}/{image.split(':')[0]}:{version}"
        if name!="nginx":
            service.pop("ports",None)
        else:
            service["ports"]=[{"target":80,"published":8080,"protocol":"tcp","mode":"host"}]
        # Swarm retains stateful local volumes on the labeled storage node.
        if name in infrastructure:
            placement="node.labels.fitness.storage == true"
        elif name in ("ray-worker","spark-worker-1","coordinator-a","app-a","gateway-a"):
            placement="node.labels.fitness.zone == a"
        elif name in ("ray-worker-2","spark-worker-2","coordinator-b","app-b","gateway-b"):
            placement="node.labels.fitness.zone == b"
        else:
            placement="node.role == manager"
        service["deploy"]={
            "placement":{"constraints":[placement]},"replicas":1,
            "restart_policy":{"condition":"any","delay":"5s"},
            "update_config":{"parallelism":1,"order":"stop-first","delay":"5s","failure_action":"rollback"},
        }
        if name=="nginx":
            deploy=service["deploy"]
            deploy["restart_policy"]["condition"]="on-failure"
        mounts=[]
        for item in service.get("volumes",[]):
            item=dict(item)
            if item["source"] in ("analytics","checkpoints"):
                item={"type":"bind","source":str(shared/item["source"]),"target":item["target"],"read_only":False}
            # Compose may add local bind-mount defaults older Swarm cannot decode.
            item.pop("bind",None)
            mounts.append(item)
        if mounts:
            service["volumes"]=mounts
        output["services"][name]=service
    return output


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("configuration",type=Path)
    cli.add_argument("--image-prefix",required=True)
    cli.add_argument("--version",default="lab")
    cli.add_argument("--tier",choices=("infrastructure","complete"),default="complete")
    cli.add_argument("--shared",required=True,type=Path)
    args=cli.parse_args()
    if not args.shared.is_absolute():
        cli.error("--shared must be absolute and available on every node")
    print(json.dumps(manifest(json.loads(args.configuration.read_text()),args.image_prefix,
                              args.version,args.tier,args.shared),indent=2))
