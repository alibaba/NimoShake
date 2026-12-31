#!/bin/bash
# Start the MongoDB 4.4 topology the unit tests expect:
#
#   nimo-rs     27119  single-node replica set nshrs (mgo + driver target)
#   nimo-cfg    27120  config server, replSet nshcfg
#   nimo-sh1    27121  shard, replSet nshsh1
#   nimo-mongos 27118  mongos in front of nshcfg / nshsh1
#
# The tests still use the legacy mgo client, which cannot speak the MongoDB 7.0
# wire protocol, so mongo:4.4 is required. Host networking keeps 127.0.0.1
# working unchanged in CI.
set -euo pipefail

MONGO_IMAGE="${MONGO_IMAGE:-mongo:4.4.30}"

fail() {
  echo "::error::$*" >&2
  for c in nimo-rs nimo-cfg nimo-sh1 nimo-mongos; do
    docker logs "$c" >&2 2>/dev/null || true
  done
  exit 1
}

wait_ping() { # container port
  for _ in $(seq 1 60); do
    if [ "$(docker exec "$1" mongo --quiet --port "$2" --eval 'db.adminCommand({ping: 1}).ok' 2>/dev/null)" = "1" ]; then
      return 0
    fi
    sleep 1
  done
  fail "timed out waiting for $1 on port $2"
}

wait_primary() { # container port
  for _ in $(seq 1 60); do
    if [ "$(docker exec "$1" mongo --quiet --port "$2" --eval 'db.hello().isWritablePrimary' 2>/dev/null)" = "true" ]; then
      return 0
    fi
    sleep 1
  done
  fail "$1 did not become a writable primary"
}

docker run -d --name nimo-rs --network host "$MONGO_IMAGE" \
  --replSet nshrs --bind_ip 127.0.0.1 --port 27119 >/dev/null
docker run -d --name nimo-cfg --network host "$MONGO_IMAGE" \
  --configsvr --replSet nshcfg --bind_ip 127.0.0.1 --port 27120 >/dev/null
docker run -d --name nimo-sh1 --network host "$MONGO_IMAGE" \
  --shardsvr --replSet nshsh1 --bind_ip 127.0.0.1 --port 27121 >/dev/null

wait_ping nimo-rs 27119
wait_ping nimo-cfg 27120
wait_ping nimo-sh1 27121

docker exec nimo-rs mongo --quiet --port 27119 \
  --eval 'rs.initiate({_id: "nshrs", members: [{_id: 0, host: "127.0.0.1:27119"}]})' >/dev/null
docker exec nimo-cfg mongo --quiet --port 27120 \
  --eval 'rs.initiate({_id: "nshcfg", configsvr: true, members: [{_id: 0, host: "127.0.0.1:27120"}]})' >/dev/null
docker exec nimo-sh1 mongo --quiet --port 27121 \
  --eval 'rs.initiate({_id: "nshsh1", members: [{_id: 0, host: "127.0.0.1:27121"}]})' >/dev/null

wait_primary nimo-rs 27119
wait_primary nimo-cfg 27120
wait_primary nimo-sh1 27121

docker run -d --name nimo-mongos --network host "$MONGO_IMAGE" mongos \
  --configdb nshcfg/127.0.0.1:27120 --bind_ip 127.0.0.1 --port 27118 >/dev/null
wait_ping nimo-mongos 27118

docker exec nimo-mongos mongo --quiet --port 27118 \
  --eval 'sh.addShard("nshsh1/127.0.0.1:27121")' >/dev/null

echo "MongoDB 4.4 fixture ready on 27118 (mongos) / 27119 (replica set)"
