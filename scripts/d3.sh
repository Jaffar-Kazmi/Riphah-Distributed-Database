#!/usr/bin/env bash
# Deliverable 3 runner: break the cluster and prove what survives. Run from the repository root.
#
#   bash scripts/d3.sh primaries            show the current primary of every shard
#   bash scripts/d3.sh t1 <M|L|F> [run-id]  T1: kill the primary of one shard under write load
#   bash scripts/d3.sh t2 <M|L|F> <1|majority>   T2: cut one member off the network (run it twice)
#   bash scripts/d3.sh t3                   T3: concurrent clients, with and without the safeguard
#   bash scripts/d3.sh t4                   T4 bonus: stop the only router for 15 seconds under write load
#
# Optional settings for T1 (defaults in brackets): DUR=seconds of writing [60], KILL_AT=second to kill [15], WAIT=seconds
# to wait after restarting the killed container [45]. Example for the live demo: DUR=40 WAIT=25 bash scripts/d3.sh t1 L LIVE
# Raw output is written to the results folder (d3_*.log, d3_*.csv, d3_*.json).
# Never use "docker compose down -v": it deletes all data.

set -u
NET="riphah-ddb_default"
mkdir -p results
LG="docker compose run --rm -T loadgen python src/d3.py"

first_member() { case "$1" in M) echo m1;; L) echo l1;; F) echo f1;; *) echo "campus must be M, L or F" >&2; exit 1;; esac; }
rs_of()        { case "$1" in M) echo shardMain;; L) echo shardLahore;; F) echo shardFaisalabad;; esac; }

wait_for() {   # wait_for "text" file : wait up to 60 s for text to appear in file
  for _ in $(seq 1 120); do grep -q "$1" "$2" 2>/dev/null && return 0; sleep 0.5; done
  echo "timed out waiting for '$1' in $2"; cat "$2"; return 1
}

# Ask any member which one is the primary right now.
primary_of() {
  docker compose exec -T "$1" mongosh --port 27018 --quiet \
    --eval "print(db.hello().primary.split(':')[0])" | tr -d '\r\n'
}

members_status() {
  docker compose exec -T "$1" mongosh --port 27018 --quiet \
    --eval "rs.status().members.forEach(function(m){ print(m.name, m.stateStr, m.optimeDate.toISOString()) })"
}

cmd_primaries() {
  for c in M L F; do
    echo "$(rs_of $c): primary is $(primary_of "$(first_member $c)")"
  done
}

cmd_t1() {
  c="${1:?campus M, L or F}"; run="${2:-T1_$c}"
  f="$(first_member "$c")"
  p="$(primary_of "$f")"
  id="$(docker compose ps -q "$p")"
  log="results/d3_t1_${run}.log"; ev="results/d3_t1_${run}_events.log"
  echo "T1 run=$run  shard=$(rs_of "$c")  primary to kill=$p" | tee "$ev"
  members_status "$f" | tee -a "$ev"

  $LG t1-run --run "$run" --duration "${DUR:-60}" > "$log" 2>&1 &
  wp=$!
  wait_for "WRITERS RUNNING" "$log" || exit 1
  # Keep the killed container down until we start it ourselves.
  docker update --restart=no "$id" >/dev/null
  sleep "${KILL_AT:-15}"
  echo "KILL $p at $(date +%T)" | tee -a "$ev"
  docker compose kill "$p" 2>&1 | tee -a "$ev"
  wait "$wp"
  echo "writers finished at $(date +%T)" | tee -a "$ev"

  echo "starting $p again at $(date +%T)" | tee -a "$ev"
  docker update --restart=unless-stopped "$id" >/dev/null
  docker compose start "$p" 2>&1 | tee -a "$ev"
  sleep "${WAIT:-45}"
  echo "members after recovery:" | tee -a "$ev"
  members_status "$f" | tee -a "$ev"

  cat "$log"
  $LG t1-verify --run "$run" | tee "results/d3_t1_${run}_verify.log"
}

cmd_t2() {
  c="${1:?campus M, L or F}"; w="${2:?write concern 1 or majority}"
  run="T2_${c}_w${w}"
  f="$(first_member "$c")"
  p="$(primary_of "$f")"
  id="$(docker compose ps -q "$p")"
  log="results/d3_t2_${run}.log"; ev="results/d3_t2_${run}_events.log"
  echo "T2 run=$run  shard=$(rs_of "$c")  member to isolate=$p (the current primary)  w=$w" | tee "$ev"
  members_status "$f" | tee -a "$ev"

  $LG t2-clean --campus "$c"
  docker compose cp scripts/t2-writer.js "$p:/tmp/t2-writer.js"
  docker compose exec -T -e RUN="$run" -e W="$w" -e CAMPUS="$c" -e DURATION=80 -e WTIMEOUT_MS=3000 \
    "$p" mongosh --port 27018 --quiet --file /tmp/t2-writer.js > "$log" 2>&1 &
  wp=$!
  wait_for "WRITER STARTED" "$log" || exit 1

  sleep 10
  echo "DISCONNECT $p from $NET at $(date +%T)" | tee -a "$ev"
  docker network disconnect "$NET" "$id" 2>&1 | tee -a "$ev"
  sleep 40
  echo "RECONNECT $p to $NET at $(date +%T)  (40 seconds cut off)" | tee -a "$ev"
  docker network connect --alias "$p" "$NET" "$id" 2>&1 | tee -a "$ev"

  wait "$wp"
  echo "writer finished at $(date +%T); waiting 45 s for the member to rejoin and roll back" | tee -a "$ev"
  sleep 45
  echo "members after the partition healed:" | tee -a "$ev"
  members_status "$f" | tee -a "$ev"

  cat "$log"
  $LG t2-verify --run "$run" --campus "$c" | tee "results/d3_t2_${run}_verify.log"
}

cmd_t4() {
  # Bonus: the router (mongos) is a single point of failure. Stop it for about 25 seconds under write load.
  run="${1:-T4_router}"
  log="results/d3_t4_${run}.log"; ev="results/d3_t4_${run}_events.log"
  echo "T4 bonus: stop the only router (mongos) for about 25 seconds" | tee "$ev"
  $LG t4-run --run "$run" --duration 40 > "$log" 2>&1 &
  wp=$!
  wait_for "T4 ROUTER TEST RUNNING" "$log" || exit 1
  sleep 10
  echo "STOP mongos at $(date +%T)" | tee -a "$ev"
  docker compose stop mongos 2>&1 | tee -a "$ev"
  sleep 15
  echo "START mongos at $(date +%T)" | tee -a "$ev"
  docker compose start mongos 2>&1 | tee -a "$ev"
  wait "$wp"
  cat "$log"
}

cmd_t3() {
  $LG t3 | tee results/d3_t3.log
}

case "${1:-}" in
  primaries) cmd_primaries;;
  t1) shift; cmd_t1 "$@";;
  t2) shift; cmd_t2 "$@";;
  t3) cmd_t3;;
  t4) shift; cmd_t4 "$@";;
  *) sed -n 2,16p "$0";;
esac
