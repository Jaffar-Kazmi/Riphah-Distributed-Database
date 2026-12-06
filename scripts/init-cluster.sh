#!/usr/bin/env bash
# One-shot cluster initialisation, run by the "init" service.
# 1. start the config replica set and the three shard replica sets
# 2. register the shards with mongos, define campus zones, shard the collections
set -euo pipefail

wait_for() {  # host port
  until mongosh --quiet --host "$1" --port "$2" --eval 'quit(0)' >/dev/null 2>&1; do sleep 2; done
}

init_rs() {  # replica-set-name  comma-separated-hosts  configsvr(0|1)
  local first="${2%%,*}"
  local host="${first%%:*}" port="${first##*:}"
  echo "Initialising replica set $1 through $first"
  RS_NAME="$1" RS_HOSTS="$2" RS_CONFIGSVR="$3" \
    mongosh --quiet --host "$host" --port "$port" --file /scripts/init-rs.js
}

echo "Waiting for all mongod containers to accept connections..."
for hp in cfg1:27019 cfg2:27019 cfg3:27019 \
          m1:27018 m2:27018 m3:27018 \
          l1:27018 l2:27018 l3:27018 \
          f1:27018 f2:27018 f3:27018; do
  wait_for "${hp%%:*}" "${hp##*:}"
done

init_rs cfgRS           "cfg1:27019,cfg2:27019,cfg3:27019" 1
init_rs shardMain       "m1:27018,m2:27018,m3:27018"       0
init_rs shardLahore     "l1:27018,l2:27018,l3:27018"       0
init_rs shardFaisalabad "f1:27018,f2:27018,f3:27018"       0

echo "Waiting for mongos..."
wait_for mongos 27017

mongosh --quiet --host mongos --port 27017 --file /scripts/shard-setup.js
