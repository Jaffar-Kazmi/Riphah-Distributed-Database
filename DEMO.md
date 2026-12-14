# Demo and Presentation Guide, Deliverable 2

This guide is for the presentation of Deliverable 2, the distributed build. The presentation is 8 minutes plus 3 minutes of questions, and the live demo may take at most 3 minutes. All commands are run from the repository folder.

## Before the presentation

Run the check about ten minutes before and once more just before going on. It changes nothing and takes a few seconds.

```
docker compose ps
docker compose run --rm --entrypoint bash init /scripts/preflight.sh
```

The first command should list 13 containers, all with the status Up. The second prints PASS or FAIL for every item the demo depends on and ends with ALL CHECKS PASSED when the cluster and the result files are ready. If it ends with NOT READY, read the FAIL lines.

If containers are stopped, for example after a restart of the computer, start the database containers with the command below, wait about one minute for the replica sets to elect their primaries, and run the check again. The data is kept in Docker volumes, so nothing needs to be loaded again. Do not use `down -v`, because it deletes all data.

```
docker compose start cfg1 cfg2 cfg3 m1 m2 m3 l1 l2 l3 f1 f2 f3 mongos
```

If the check reports leftover benchmark documents, a benchmark was stopped before it could clean up. Remove them with the command below and run the check again.

```
docker compose run --rm --entrypoint mongosh init --quiet --host mongos --eval "db.getSiblingDB('riphah').enrollments.deleteMany({semester: /^BENCH-/})"
```

If one shard member shows different counts right after a benchmark, wait ten seconds and run the check again, because a secondary may still be catching up. If a result file is missing, the README explains which command creates it.

Do not run a benchmark in the hour before the presentation, because it uses most of the computer for several minutes and the demo would be slow. Open two terminals in advance, enlarge the font so the back of the room can read it, and run `clear` in both.

## Timing

The slides and the demo fit in about 7 minutes 40 seconds, which leaves a little slack. Slide 1 takes 20 seconds. Slide 2 and the live demo take 2 minutes 40 seconds together. Slide 3 takes 30 seconds because the demo has just shown the distribution. Slide 4, replication, takes 45 seconds. Slide 5, routing, takes 30 seconds for the same reason as slide 3. Slide 6, the benchmark, takes 1 minute. Slide 7, why the cluster is slower, takes 1 minute 15 seconds and is the slide where the marks for analysis are won, so do not rush it. Say plainly that the cluster levels off, that the router hop and the majority wait explain its cost at one client but not the levelling off, that the CPU test showed the 8 CPUs about 89 percent busy at 16 clients, so CPU contention is the likely cause, and that disk and the single node's CPU were not measured, so it is likely and not proven. Say what you measured and what you did not. Slide 8 takes 40 seconds.

With four people, a simple split is one person for slides 1 and 2 and the demo, one for slides 3 to 5, one for slides 6 and 7, and one for slide 8 and the questions. Everyone should read the answers below, because the instructor may direct a question to any of you.

## The live demo, step by step

Start on slide 2 and then switch to the terminal.

First run `docker compose ps`. Say that the whole cluster is running: 13 containers, which are three shards of three members each, three configuration servers and one router. This takes about 15 seconds.

Then run the demo script.

```
docker compose run --rm --entrypoint mongosh init --quiet --host mongos --file /scripts/demo.js
```

The script prints four blocks. The first block lists the three shards behind the router, each in its own campus zone. Say that each shard is a replica set of three members and that the zone keeps each campus on its own shard.

The second block is the output of `getShardDistribution()` for enrollments. Point at the Totals part at the bottom, which shows Main with about 50 percent, Lahore 30 percent and Faisalabad 20 percent. Say that the distribution is not even on purpose: the zones pin each campus to its own shard, and the campuses have different sizes. The price is that Main holds half of the data and takes the most load.

The third block is the targeted query, Q2, the student schedule. It shows the router stage SINGLE_SHARD and one shard used. Say that the filter names the campus and the student id, which is the shard key, so the router sent the query to Lahore only and Lahore answered from the shard key index.

The fourth block is the scatter-gather query, Q3, the course roster. It shows SHARD_MERGE and three shards used. Say that the filter has no campus, so the router had to ask every shard and merge the answers. This is the price of the shard key we chose, and it is acceptable because Q2 is 45 percent of our workload and Q3 only 5 percent. The last line of the output repeats the result: Q2 reached 1 of 3 shards and Q3 reached 3 of 3.

Then return to the slides at slide 3.

## If something goes wrong during the demo

If a command fails or hangs, do not troubleshoot in front of the class. Say that you will show the saved output of the same commands from a real run, and open `results/d2_evidence.txt`, which contains the distribution, the replication check and the explain output for all four queries. Then continue with the slides. A demo that fails calmly with saved evidence loses far fewer marks than a long silence.

Do not stop, kill or restart any container during this demo. Failure testing belongs to Deliverable 3.

## Questions you may be asked

### Why is the distribution uneven?

It is uneven by design. The shard key is the campus followed by the student or course id, and zones pin each campus range to its own shard. The shards therefore hold exactly their campus share, which is 50, 30 and 20 percent. A hashed key would balance the shards, but it would spread every campus over all three shards and lose the locality that the design is built on.

### Why does Main show three chunks and the other shards one?

Chunks are key ranges. Our zones cover the campus values F, L and M, and the full key space also has a range below F and a range above Z. Those two ranges are empty and belong to Main, so Main shows three chunks and all of its data sits in one of them. The output of `chunks.js` shows the ranges.

### Why is the cluster slower than the single node?

On one machine the cluster does more work for the same request. Every request passes through the router, which adds about 0.5 milliseconds to a Q2 read with one client (0.50 ms on the single node, 0.99 ms on the cluster). Every critical write waits for a second member to confirm it, which we estimate at about 3.6 milliseconds of the critical write (4.70 ms against 8.82 ms, less the 0.5 ms hop), taken as a difference of averages. The gap grows with load: the cluster delivers 55 percent of the single node's throughput at 1 client, 59 at 4, 42 at 8 and 34 at 16. The surprising part is that the cluster levels off: from 8 to 16 clients it gains 11 percent in throughput, while the single node gains 38 percent, and even the one-shard read Q2 slows six times on the cluster (0.99 to 5.90 ms) against 3.3 times on the single node. The router and replication do not explain that. Each client waits for its reply, so throughput equals clients divided by average latency: 16 divided by 13.38 milliseconds is 1,196 operations per second, against 1,190 measured. The plateau is simply latency growing as clients are added. We ran docker stats during a 16-client cluster run at 1,232 operations per second. Four readings showed 705 to 729 percent of CPU in use out of 800, about 89 percent on average, so the 8 CPUs were nearly full. The load generator took 99 to 124 percent, the Main primary 159 to 187 percent and the router 87 to 94 percent. The Main primary is the busiest database container because Main holds half the data. That works out at about 5.8 milliseconds of CPU time per operation, including the load generator, which is our own estimate from the totals. We therefore think CPU contention is the main cause of the plateau, because 13 containers and the load generator share 8 CPUs. We did not measure disk use or the single node's CPU, so this is likely and not proven. An earlier reading on a slower laptop showed only 56 percent, which is why we repeated it at the final speed.

### Did you measure the CPU of the single node?

No. We measured the cluster only, so we cannot say how much CPU the single node used for its 3,532 operations per second. The cluster does more work per operation, because of the router, the replication and the load spread over many processes, and it ran out of spare CPU on this laptop at about a third of the single node's throughput. Measuring the single node the same way is the obvious next step.

### Would it be faster on separate machines?

We expect throughput to grow with the number of shards, because Q2, Q4 and Q1, which are 68 percent of the workload, each go to a single shard and the shards could then work in parallel on their own CPUs and disks. We expect single-client latency not to improve, because the router hop and the wait for a second member would become real network delays. This is an expectation. We have not run it. Our CPU test points to CPU contention as the limit on one machine, which separate machines would remove, but we did not measure disk, so we cannot prove it.

### Why do writes use majority acknowledgement?

The enrollment write is the critical write, so it is acknowledged only after a majority of the shard's three members have it in their journal. If the primary fails right after the acknowledgement, a majority still holds the write and it is not rolled back. The cost is the extra wait that we measured. Deliverable 3 tests this by killing a primary.

### Is the scatter-gather query a problem?

It touches all three shards, so it is slower and uses more resources than a targeted query. We accepted it in the design because it is only 5 percent of the workload. If it became frequent, we would consider a second copy of the data keyed by course for the roster query, at the cost of extra storage and extra writes.

### What are the single points of failure?

The cluster has one router, so if it stops, clients cannot reach the database. The config servers and every shard are replica sets of three members, so they survive the loss of one member. A production design would run one router per campus. Deliverable 3 tests the config servers and the router.

### Could the cache size explain the difference?

Every mongod uses a 0.25 GB cache. The data is about 25 MB in total, far smaller than that cache, so cache size is unlikely to be the cause. We did not test this directly.

### How reliable are the numbers?

Both systems ran three paired rounds, each a baseline run followed by a cluster run, 60 seconds per client count after a 5 second warm-up, and the slides and report show the median of the three. The rounds differed by at most 5 percent for the cluster and 15 percent for the single node (the largest was the single node at 4 clients). Our first single runs, taken earlier when the laptop was slower, gave much lower numbers for both systems, for example 264 and 139 operations per second at 1 client against 615 and 337 now. Repeats of the 4-client cluster run then gave between 665 and 827, against 522 in the first run, so we discarded the first runs and measured both systems again back to back. We do not know why the laptop was slower earlier. The first runs are kept as first_run_*.csv and every round is in results/ with the summary in repeat_runs_summary.csv. The conclusion that the cluster is slower on one machine held in every run we made.

## Command reference

All commands are run from the repository folder. The sections follow the marking scheme of the deliverable, so the part the instructor asks about can be found quickly.

### Cluster built and running

```
docker compose ps
docker compose run --rm --entrypoint bash init /scripts/preflight.sh
```

The first command lists the 13 containers. The second checks the shards, the zones, the primaries, the document counts on all nine shard members, the routing of Q2 and Q3, and the result files.

### Sharding, distribution and routing

```
docker compose run --rm --entrypoint mongosh init --quiet --host mongos --file /scripts/demo.js
docker compose run --rm --entrypoint mongosh init --quiet --host mongos --file /scripts/chunks.js
docker compose run --rm loadgen python src/verify.py
```

The first is the live demo. The second lists the key range and shard of every chunk. The third reads the documents on each shard directly, shows that no shard holds another campus's documents, and shows the explain output for the queries. It only reads.

### Replication verified

```
docker compose run --rm --entrypoint bash init /scripts/evidence.sh
cat results/d2_evidence.txt
```

The first command collects all the evidence again in about 20 seconds, including the document count on every member of every shard, and overwrites `results/d2_evidence.txt` with the new output. The second shows the saved output of the real run without running anything, which is the fallback if Docker is slow.

### Benchmark comparison

```
column -s, -t results/results.csv
column -s, -t results/cluster_per_op.csv
cat results/repeat_runs_summary.csv
cat results/d2_cpu_summary.txt
open results/benchmark_chart.png
```

These show the baseline against cluster table, the per operation latencies of the cluster, every round with its spread, the CPU readings, and the chart. On Linux use `xdg-open` instead of `open`.

### Typing queries live

```
docker compose run --rm --entrypoint mongosh init --host mongos
```

This opens a shell on the router. Useful lines to type are `use riphah`, `db.enrollments.getShardDistribution()`, `db.enrollments.find({campus: 'L', sid: 15500}).explain('executionStats')`, `db.enrollments.find({cid: 5}).explain('executionStats')`, `db.students.countDocuments()` and `sh.status()`. Type `exit` to leave. Rehearse this once before the presentation.

### Running a small benchmark live

Only do this if the instructor asks, and never stop it with Ctrl+C, because a stopped benchmark leaves test documents behind. It takes about 20 seconds and writes two extra files with the label in their names. Its numbers can differ a little from the slides, because a 10 second run is short; our rehearsal gave 856 operations per second at 4 clients against 877 on the slide. If it is run, say so before the numbers appear.

```
docker compose run --rm loadgen python src/bench.py --target cluster --clients 4 --duration 10 --warmup 2 --label live_demo
```

### Building everything from nothing

Do not run this before the presentation. It takes about half an hour and `down -v` deletes all data. The steps are the ones in the README: build the tools image, start the baseline, load the data and run the benchmark on it, stop the baseline, start the cluster, wait for `INIT COMPLETE` in the init log, load the same data, verify, benchmark and draw the chart.

```
docker compose --profile baseline down -v
docker compose build loadgen
docker compose up -d baseline
docker compose run --rm loadgen python src/generate.py --target baseline --reset
docker compose run --rm loadgen python src/bench.py --target baseline
docker compose stop baseline
docker compose up -d
docker compose logs -f init
docker compose run --rm loadgen python src/generate.py --target cluster --reset
docker compose run --rm loadgen python src/verify.py
docker compose run --rm loadgen python src/bench.py --target cluster
docker compose run --rm loadgen python src/make_chart.py
```
