#!/bin/sh
# D6.4: two Swarm nodes on one machine, as two Docker-in-Docker containers (privileged, inside the Docker VM), plus a
# registry. Nothing of the host Docker is changed: no `docker swarm init` on the host. Usage, from the project root:
#
#   tools/swarm.sh up      # nodes, registry, images, secrets, stack (takes several minutes the first time)
#   tools/swarm.sh status  # nodes and services
#   tools/swarm.sh down    # remove the stack, the nodes, the registry and their volumes
#
# Published on the host: web http://localhost:18080 (node 2: 18081), DPC API http://localhost:18000 (node 2: 18001), Postgres localhost:15432 (for the
# experiments only). The secrets are random and kept in .swarm/ (ignored by git).
# Stop the compose stand first (`make down`): both do not fit into the memory of the VM.
set -eu

NET=swarmnet
REG=swarm-registry
N1=swarm-n1
N2=swarm-n2
REGISTRY_IN=$REG:5000
TAG="${APP_TAG:-dev}"
DIR=.swarm

node_exec() { n="$1"; shift; docker exec -i -w /work "$n" "$@"; }

wait_docker() {
  i=0
  until docker exec "$1" docker info >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -lt 60 ] || { echo "$1: docker does not start" >&2; exit 1; }
    sleep 1
  done
}

up() {
  docker network inspect $NET >/dev/null 2>&1 || docker network create $NET >/dev/null
  docker run -d --name $REG --network $NET -p 5001:5000 registry:2 >/dev/null 2>&1 || docker start $REG >/dev/null
  docker run -d --privileged --name $N1 --hostname $N1 --network $NET -p 18080:8080 -p 18000:8000 -p 15432:15432 \
    docker:dind --insecure-registry=$REGISTRY_IN >/dev/null 2>&1 || docker start $N1 >/dev/null
  docker run -d --privileged --name $N2 --hostname $N2 --network $NET -p 18081:8080 -p 18001:8000 docker:dind --insecure-registry=$REGISTRY_IN \
    >/dev/null 2>&1 || docker start $N2 >/dev/null
  wait_docker $N1; wait_docker $N2
  docker exec $N1 mkdir -p /work; docker exec $N2 mkdir -p /work

  echo "images -> registry"
  docker build -q -t fitclub:"$TAG" backend >/dev/null
  docker build -q -t fitclub-membership-sim:"$TAG" sim/membership >/dev/null
  docker build -q -f deploy/swarm/Dockerfile.migrate -t fitclub-migrate:"$TAG" . >/dev/null
  for image in fitclub fitclub-membership-sim fitclub-migrate; do
    docker tag $image:"$TAG" localhost:5001/$image:"$TAG"
    docker push -q localhost:5001/$image:"$TAG" >/dev/null
  done
  docker tag fitclub:"$TAG" localhost:5001/fitclub:v2 && docker push -q localhost:5001/fitclub:v2 >/dev/null

  if ! node_exec $N1 docker node ls >/dev/null 2>&1; then
    ip="$(docker inspect -f "{{(index .NetworkSettings.Networks \"$NET\").IPAddress}}" $N1)"
    node_exec $N1 docker swarm init --advertise-addr "$ip" >/dev/null
    token="$(node_exec $N1 docker swarm join-token -q worker)"
    node_exec $N2 docker swarm join --token "$token" "$ip:2377" >/dev/null
    node_exec $N1 docker node update --label-add db=true $N1 >/dev/null
  fi

  mkdir -p $DIR
  if [ ! -f $DIR/postgres_password ]; then
    for name in postgres_password api_token jwt_secret; do
      python3 -c 'import secrets; print(secrets.token_urlsafe(32))' > $DIR/$name
    done
    printf 'postgresql://app:%s@postgres:5432/app' "$(cat $DIR/postgres_password)" > $DIR/database_url
    for name in postgres_password api_token jwt_secret database_url; do
      node_exec $N1 docker secret create $name - < $DIR/$name >/dev/null
    done
  fi
  docker exec $N1 rm -rf /work/deploy
  docker cp deploy $N1:/work/deploy
  node_exec $N1 env REGISTRY=$REGISTRY_IN APP_TAG="$TAG" docker stack deploy -c deploy/swarm/stack.yaml -c deploy/swarm/experiments.yaml fitclub
  echo "stack deployed; wait until: tools/swarm.sh status shows every service at N/N"
}

status() {
  node_exec $N1 docker node ls
  node_exec $N1 docker service ls
}

down() {
  node_exec $N1 docker stack rm fitclub >/dev/null 2>&1 || true
  docker rm -f -v $N1 $N2 $REG >/dev/null 2>&1 || true
  docker network rm $NET >/dev/null 2>&1 || true
  rm -rf $DIR
}

case "${1:-}" in
  up) up ;;
  status) status ;;
  down) down ;;
  *) echo "usage: $0 up|status|down" >&2; exit 2 ;;
esac
