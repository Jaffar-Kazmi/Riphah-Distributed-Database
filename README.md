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

## Notes and limits

All containers share one machine, so absolute numbers measure this laptop, not three real campuses. The benchmark compares the two setups on the same hardware under the same workload. Every mongod uses a 0.25 GB WiredTiger cache, so the per-node settings match. The cluster has one mongos, which is a single point of failure; a production design would run one per campus. Failure, partition and concurrency tests are a later deliverable and are not part of this repository yet.

Files ending in `.sh` and `.js` must keep Unix line endings; `.gitattributes` enforces this on Windows.

