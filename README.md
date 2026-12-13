# Distributed Database for Riphah University (MongoDB 7, Docker Compose)

This repository implements the three-campus distributed database from the team's design report (Main, Lahore, Faisalabad) as a sharded MongoDB cluster with replica sets, and measures it against a single node baseline. Everything runs from Docker Compose. The only host requirement is Docker Desktop with at least 6 GB of memory assigned to Docker.

## What gets built

The cluster has 13 containers: a config server replica set (cfg1 to cfg3), three shard replica sets of three members each (m1 to m3 for Main, l1 to l3 for Lahore, f1 to f3 for Faisalabad), and one query router (mongos). A one-shot `init` container configures it. A separate `baseline` container runs one plain mongod. A `loadgen` container holds the Python tools and is used for loading data, benchmarking and charting, so no Python is needed on the host.

The fragmentation from the report maps to MongoDB as follows.

| Report design | MongoDB implementation |
|---|---|
| STUDENT fragmented by campus | `students`, shard key `{campus, sid}`, one zone per campus pinned to that campus shard |
| ENROLL derived from STUDENT through SID | `enrollments` carries the student's `campus`, shard key `{campus, sid}`, same zones, so a student's enrollments sit with the student |
| COURSE fragmented by offering campus | `courses`, shard key `{campus, cid}`, same zones |
| FACULTY_PUBLIC replicated at all campuses | `faculty_public`, shard key `{site, fid}`, three full copies (site M, L, F), each copy pinned to its campus shard |
| FACULTY_PAYROLL kept at Main only | `faculty_payroll`, not sharded, stored on the Main shard (primary shard of the database) |

The dataset has 275,700 documents: 30,000 students, 240,000 enrollments, 900 courses, 3,600 faculty directory rows (1,200 x 3 copies) and 1,200 payroll rows. About 5% of enrollments are cross-campus electives, as in the brief. The generator is seeded, so the baseline and the cluster hold identical data.

## Workload

The load script is the same for the baseline and the cluster. It issues 100 weighted operations: 45 student schedule lookups (Q2), 20 faculty directory reads (Q4), 5 course rosters (Q3), 3 low CGPA lists (Q1), 1 active students per program aggregation (Q6), 1 payroll report (Q5), 15 enrollments (the critical write, `w: majority, j: true`) and 10 grade updates (`w: majority, j: true`). Each concurrency level runs 5 seconds of warm-up that is not recorded, followed by 60 recorded seconds.

## Run it from a clean clone

Step 1, build the tools image and run the single node baseline.

```
docker compose build loadgen
docker compose up -d baseline
docker compose run --rm loadgen python src/generate.py --target baseline --reset
docker compose run --rm loadgen python src/bench.py --target baseline
docker compose stop baseline
```

Step 2, start the cluster. Wait until the init log ends with `INIT COMPLETE` (about one to three minutes), then press Ctrl+C to leave the log view.

```
docker compose up -d
docker compose logs -f init
```

Step 3, load the same data into the cluster, check the placement, and run the same benchmark.

```
docker compose run --rm loadgen python src/generate.py --target cluster --reset
docker compose run --rm loadgen python src/verify.py
docker compose run --rm loadgen python src/bench.py --target cluster
docker compose run --rm loadgen python src/make_chart.py
```

Results appear in the `results` folder: `baseline_results.csv`, `cluster_results.csv`, the merged `results.csv`, per-operation latency files and `benchmark_chart.png`. A quick smoke test of the benchmark takes about 20 seconds: add `--clients 2 --duration 5 --warmup 2` to the bench command.

To start again from nothing, run `docker compose --profile baseline down -v`.

## Checking the design

`verify.py` prints the document counts, the number of documents on each shard read directly from the shard, the number of documents on a shard that belong to another campus (must be zero), and the explain output showing that Q2 and Q4 go to one shard while the roster query Q3 goes to all three. This is the evidence that locality is working.

## Deliverable 2 evidence

One command collects the distribution, replication and routing evidence and saves it to `results/d2_evidence.txt`. It prints the data per shard, the chunks per shard, the `getShardDistribution()` output for students and enrollments, the document count on every member of every shard (read directly from each member), and the `explain()` output for Q2, Q4 and Q1 (targeted) and Q3 (scatter-gather).

```
docker compose run --rm --entrypoint bash init /scripts/evidence.sh
```

`scripts/chunks.js` lists the key range and shard of every chunk of students and enrollments. It explains why the Main shard shows three chunks while Lahore and Faisalabad show one: two of the Main chunks are empty key ranges below F and above Z at the edges of the zones.

```
docker compose run --rm --entrypoint mongosh init --quiet --host mongos --file /scripts/chunks.js
```

Before presenting or submitting, one command checks that the cluster is healthy (3 shards, a primary and two secondaries in every replica set, identical counts on all nine shard members, the expected number of documents, no leftover benchmark documents, Q2 reaching one shard and Q3 reaching three) and that the result files are in the `results` folder. It changes nothing.

```
docker compose run --rm --entrypoint bash init /scripts/preflight.sh
```

The live demo (about two minutes) shows the shards behind the router, the distribution of enrollments, one targeted query and one scatter-gather query. `DEMO.md` has the full presentation plan, what to say at each step, and answers to likely questions.

```
docker compose ps
docker compose run --rm --entrypoint mongosh init --quiet --host mongos --file /scripts/demo.js
```

To check CPU use during the cluster benchmark, take `docker stats` snapshots while a 16-client run is going. This one command runs the benchmark and saves four snapshots to `results/d2_cpu_stats_v2.txt`:

```
(sleep 15; for i in 1 2 3 4; do docker stats --no-stream; echo; sleep 5; done > results/d2_cpu_stats_v2.txt) & docker compose run --rm loadgen python src/bench.py --target cluster --clients 16 --duration 40 --warmup 5 --label cluster_cpu2; wait; cat results/d2_cpu_stats_v2.txt
```

Our readings are summarised in `results/d2_cpu_summary.txt`: the containers used 705 to 729 percent of the 800 percent available (about 89 percent on average), so the CPUs were nearly full at 16 clients. An earlier reading in `results/d2_cpu_stats.txt` showed only 56 percent, but it was taken when the laptop was slower and the cluster ran at 691 operations per second, so it was repeated.

The paired rounds are run with one command, which takes about 30 minutes and should be left alone with other programs closed:

```
docker compose up -d --force-recreate baseline && sleep 15 && for r in 1 2 3; do docker compose run --rm loadgen python src/bench.py --target baseline --label base_r$r && docker compose run --rm loadgen python src/bench.py --target cluster --label clus_r$r; echo "ROUND $r DONE"; done; docker compose stop baseline
docker compose run --rm loadgen python src/summarize_repeats.py
docker compose run --rm loadgen python src/make_chart.py
```

Final numbers come from three paired rounds, each one baseline run followed by one cluster run, back to back (`--label base_r1`, `clus_r1` and so on). `src/summarize_repeats.py` takes the median of the rounds for every client count and writes `baseline_results.csv`, `cluster_results.csv`, the per operation files and `repeat_runs_summary.csv`, which lists every round with its minimum and maximum; `make_chart.py` then draws the chart. The rounds differed by at most 5 percent for the cluster and 15 percent for the single node. Our first single runs were taken when the laptop was slower and gave much lower numbers for both systems (264 and 139 operations per second at 1 client, against 615 and 337 in the paired rounds), and repeats of the 4-client cluster run gave between 665 and 827 operations per second against 522 in the first run, so those first runs were discarded and are kept as `first_run_*.csv`. The files `base_r*`, `clus_r*`, `check4_*`, `live_demo_*` and `cluster_cpu_*` in `results/` are the raw runs and are kept as evidence.

## Notes and limits

All containers share one machine, so absolute numbers measure this laptop, not three real campuses. The benchmark compares the two setups on the same hardware under the same workload. Every mongod uses a 0.25 GB WiredTiger cache, so the per-node settings match. The cluster has one mongos, which is a single point of failure; a production design would run one per campus. Failure, partition and concurrency tests are a later deliverable and are not part of this repository yet.

Files ending in `.sh` and `.js` must keep Unix line endings; `.gitattributes` enforces this on Windows.
