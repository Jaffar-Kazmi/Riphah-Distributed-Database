#!/usr/bin/env python3
"""Deliverable 3 tools: primary failure (T1), partition checks (T2), concurrency (T3).

The shell runner scripts/d3.sh starts these tools and does the things only the host can do
(kill a container, cut a network). Run through the loadgen container, for example:

    docker compose run --rm -T loadgen python src/d3.py t1-run --run R1 --duration 60
    docker compose run --rm -T loadgen python src/d3.py t1-verify --run R1
    docker compose run --rm -T loadgen python src/d3.py t2-verify --run R2 --campus L --w majority
    docker compose run --rm -T loadgen python src/d3.py t3
    docker compose run --rm -T loadgen python src/d3.py t4-run      (bonus: router outage)

Raw logs and summaries are written to the results folder.
"""
import argparse
import collections
import csv
import json
import os
import random
import re
import sys
import threading
import time
from pathlib import Path

from pymongo import MongoClient, WriteConcern
from pymongo.errors import PyMongoError

import common as C

RESULTS = Path(os.environ.get("RESULTS_DIR") or Path(__file__).resolve().parent.parent / "results")
ROUTER = C.TARGETS["cluster"]
MEMBERS = {"M": ["m1", "m2", "m3"], "L": ["l1", "l2", "l3"], "F": ["f1", "f2", "f3"]}
RSNAME = {"M": "shardMain", "L": "shardLahore", "F": "shardFaisalabad"}
NAMES = {"M": "Main", "L": "Lahore", "F": "Faisalabad"}
CRITICAL = WriteConcern(w="majority", j=True)   # the design's setting for the critical operation


def say(text=""):
    print(text, flush=True)


# ----------------------------------------------------------------------------------------- T1
def t1_run(a):
    """Write the critical operation through the router, one or more streams per campus, while the
    host kills a shard primary. Every attempt is logged with its start and end time."""
    run = a.run
    prefix = f"T1-{run}-"
    log, lock = [], threading.Lock()
    per_sec = {c: collections.Counter() for c in C.CAMPUSES}
    kw = dict(serverSelectionTimeoutMS=30000, connectTimeoutMS=5000, socketTimeoutMS=60000)
    t0 = time.time()
    stop_at = t0 + a.duration

    def stream(campus, w):
        cli = MongoClient(ROUTER, **kw)
        coll = cli[C.DB_NAME].get_collection("enrollments", write_concern=CRITICAL)
        lo, hi = C.STUDENT_RANGES[campus]
        rng = random.Random(f"{run}-{campus}-{w}")
        seq = 0
        while time.time() < stop_at:
            seq += 1
            doc = {"campus": campus, "sid": rng.randint(lo, hi), "cid": C.random_course(rng, campus),
                   # the collection has a unique index on (campus, sid, cid, semester), so every attempt gets its own semester value
                   "semester": f"{prefix}{campus}{w}-{seq}", "w": w, "seq": seq, "grade": None}
            ts, ok, err = time.time(), 1, ""
            try:
                coll.insert_one(doc)
            except PyMongoError as e:
                ok, err = 0, type(e).__name__
            te = time.time()
            with lock:
                log.append((campus, w, seq, round(ts - t0, 4), round(te - t0, 4), ok, err))
                if ok:
                    per_sec[campus][int(te - t0)] += 1
            if not ok:
                time.sleep(0.05)

    threads = [threading.Thread(target=stream, args=(c, w), daemon=True)
               for c in C.CAMPUSES for w in range(a.writers)]
    for t in threads:
        t.start()
    say(f"WRITERS RUNNING run={run} start={time.strftime('%H:%M:%S')} duration={a.duration}s "
        f"writers_per_campus={a.writers} write concern w=majority j=true")
    say("acknowledged writes in the last second:")
    for s in range(int(a.duration)):
        while time.time() < t0 + s + 1:
            time.sleep(0.05)
        say(f"  t={s + 1:3d}s   Main {per_sec['M'][s]:5d}   Lahore {per_sec['L'][s]:5d}   Faisalabad {per_sec['F'][s]:5d}")
    for t in threads:
        t.join(timeout=60)

    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"d3_t1_{run}.csv"
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["campus", "writer", "seq", "start_s", "end_s", "acknowledged", "error"])
        w.writerows(sorted(log, key=lambda r: r[4]))
    say(f"\nwrote {path}")
    summary = {"run": run, "duration_s": a.duration, "campuses": {}}
    say("\nSUMMARY BY CAMPUS (the longest pause is the longest time with no acknowledged write)")
    say(f"  {'campus':<11}{'attempts':>9}{'acknowledged':>14}{'failed':>8}{'longest pause':>15}   where")
    for c in C.CAMPUSES:
        rows = [r for r in log if r[0] == c]
        acks = sorted(r[4] for r in rows if r[5])
        points = [0.0] + acks + [min(a.duration, max([r[4] for r in rows] + [0.0]))]
        gap, at = 0.0, 0.0
        for x, y in zip(points, points[1:]):
            if y - x > gap:
                gap, at = y - x, x
        failed = sum(1 for r in rows if not r[5])
        summary["campuses"][c] = {"attempts": len(rows), "acknowledged": len(acks), "failed": failed,
                                  "longest_pause_s": round(gap, 2), "pause_starts_at_s": round(at, 2)}
        say(f"  {NAMES[c]:<11}{len(rows):>9}{len(acks):>14}{failed:>8}{gap:>13.2f} s   from t={at:.1f}s to t={at + gap:.1f}s")
    with open(RESULTS / f"d3_t1_{run}_summary.json", "w") as f:
        json.dump(summary, f, indent=1)
    say("\nNext: after the killed container is started again, run t1-verify with the same run id.")


def t1_verify(a):
    """Compare what the router acknowledged with what is actually stored."""
    run = a.run
    flt = {"$regex": f"^T1-{run}-"}
    acked = collections.defaultdict(set)
    with open(RESULTS / f"d3_t1_{run}.csv") as f:
        for r in csv.DictReader(f):
            if r["acknowledged"] == "1":
                acked[r["campus"]].add((int(r["writer"]), int(r["seq"])))
    cli = MongoClient(ROUTER, serverSelectionTimeoutMS=30000)
    coll = cli[C.DB_NAME].get_collection("enrollments", write_concern=CRITICAL)
    say(f"T1 VERIFY run={run}: acknowledged writes against writes stored in the cluster")
    say(f"  {'campus':<11}{'acknowledged':>14}{'stored':>8}{'lost':>6}{'stored, never acknowledged':>28}")
    total_lost, summary = 0, {}
    for c in C.CAMPUSES:
        stored = {(d["w"], d["seq"]) for d in coll.find({"campus": c, "semester": flt}, {"w": 1, "seq": 1})}
        lost = acked[c] - stored
        extra = stored - acked[c]
        total_lost += len(lost)
        summary[c] = {"acknowledged": len(acked[c]), "stored": len(stored), "lost": len(lost), "unacknowledged_but_stored": len(extra)}
        say(f"  {NAMES[c]:<11}{len(acked[c]):>14}{len(stored):>8}{len(lost):>6}{len(extra):>28}")
    say(f"\nRESULT: {total_lost} acknowledged write(s) lost." if total_lost else
        "\nRESULT: no acknowledged write was lost.")
    with open(RESULTS / f"d3_t1_{run}_verify.json", "w") as f:
        json.dump({"run": run, "lost_total": total_lost, "campuses": summary}, f, indent=1)
    if not a.keep:
        n = sum(coll.delete_many({"campus": c, "semester": flt}).deleted_count for c in C.CAMPUSES)
        say(f"removed {n} test documents (use --keep to keep them)")


# ----------------------------------------------------------------------------------------- T2
def _parse_ranges(ranges):
    out = set()
    for lo, hi in ranges:
        out.update(range(lo, hi + 1))
    return out


def t2_verify(a):
    """After the partition test: which of the writes acknowledged by the isolated member are still there?"""
    log = RESULTS / f"d3_t2_{a.run}.log"
    line = [l for l in open(log).read().splitlines() if l.startswith("RESULT ")]
    if not line:
        raise SystemExit(f"no RESULT line in {log}: the writer did not finish")
    res = json.loads(line[-1][7:])
    acked = _parse_ranges(res["ranges"])
    marker = f"T2-{a.run}"
    say(f"T2 VERIFY run={a.run}, write concern w={res['w']}, shard {RSNAME[a.campus]}")
    say(f"  writes attempted by the isolated member : {res['attempts']}")
    say(f"  acknowledged to the client              : {len(acked)}")
    say(f"  failed or timed out (not acknowledged)  : {res['errors']}")
    held = {}
    for h in MEMBERS[a.campus]:
        cli = MongoClient(f"mongodb://{h}:27018/?directConnection=true&readPreference=secondaryPreferred",
                          serverSelectionTimeoutMS=15000)
        held[h] = {d["seq"] for d in cli["d3_t2"]["enrollments_probe"].find({"semester": marker}, {"seq": 1})}
        cli.close()
    say("  documents held by each member after the partition healed:")
    for h, s in held.items():
        say(f"    {h}: {len(s)}")
    common = set.intersection(*held.values()) if held else set()
    consistent = len({len(s) for s in held.values()}) == 1
    survived = acked & common
    lost = acked - common
    say(f"  acknowledged writes that survived       : {len(survived)} of {len(acked)}")
    say(f"  acknowledged writes lost                : {len(lost)}")
    if not consistent:
        say("  WARNING: the members do not hold the same number of documents yet. Wait 30 seconds and run again.")
    say(f"\nRESULT: with w={res['w']}, {len(acked)} writes were acknowledged and {len(survived)} survived; {len(lost)} lost.")
    with open(RESULTS / f"d3_t2_{a.run}_summary.json", "w") as f:
        json.dump({"run": a.run, "w": res["w"], "attempts": res["attempts"], "acknowledged": len(acked),
                   "errors": res["errors"], "survived": len(survived), "lost": len(lost),
                   "held_by_member": {h: len(s) for h, s in held.items()}}, f, indent=1)


def t2_clean(a):
    cli = MongoClient("mongodb://" + ",".join(f"{h}:27018" for h in MEMBERS[a.campus]) +
                      f"/?replicaSet={RSNAME[a.campus]}", serverSelectionTimeoutMS=30000)
    cli.drop_database("d3_t2")
    say("dropped the test database d3_t2 from " + RSNAME[a.campus])


# ----------------------------------------------------------------------------------------- T3
def t3(a):
    """Last seat problem. N clients try to take the seats of one course at the same moment.
    unsafe: read the seat count, then write. safe: one conditional atomic update with majority."""
    clients = [MongoClient(ROUTER, serverSelectionTimeoutMS=30000) for _ in range(a.clients)]
    colls = [c[C.DB_NAME].get_collection("t3_course", write_concern=CRITICAL) for c in clients]
    for c in clients:
        c.admin.command("ping")          # open every connection before the race starts
    rows = []
    say(f"T3 concurrency: {a.clients} clients, {a.seats} seats, {a.students} different students "
        f"(so some students try twice), {a.rounds} rounds per variant, w=majority j=true")
    for variant in ("unsafe", "safe"):
        for rnd in range(1, a.rounds + 1):
            cid = f"T3-{variant}-{rnd}"
            colls[0].insert_one({"_id": cid, "capacity": a.seats, "seats": a.seats, "enrolled": []})
            barrier = threading.Barrier(a.clients)
            took = []

            def client(i):
                sid = 1 + (i % a.students)
                coll = colls[i]
                barrier.wait()
                try:
                    if variant == "unsafe":
                        d = coll.find_one({"_id": cid})
                        if d["seats"] > 0 and sid not in d["enrolled"]:
                            time.sleep(random.uniform(0, a.race_ms) / 1000.0)   # work between the check and the write
                            coll.update_one({"_id": cid}, {"$inc": {"seats": -1}, "$push": {"enrolled": sid}})
                            took.append(sid)
                    else:
                        r = coll.update_one({"_id": cid, "seats": {"$gt": 0}, "enrolled": {"$ne": sid}},
                                            {"$inc": {"seats": -1}, "$push": {"enrolled": sid}})
                        if r.modified_count == 1:
                            took.append(sid)
                except PyMongoError:
                    pass

            ts = [threading.Thread(target=client, args=(i,)) for i in range(a.clients)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()
            d = colls[0].find_one({"_id": cid})
            enrolled = d["enrolled"]
            oversold = max(0, len(enrolled) - a.seats)
            dup = len(enrolled) - len(set(enrolled))
            holds = oversold == 0 and dup == 0 and d["seats"] >= 0
            rows.append({"variant": variant, "round": rnd, "told_success": len(took), "final_seats": d["seats"],
                         "enrolled": len(enrolled), "oversold_by": oversold, "duplicate_students": dup,
                         "rule_holds": int(holds)})
    RESULTS.mkdir(exist_ok=True)
    with open(RESULTS / "d3_t3_rounds.csv", "w", newline="") as f:
        w = csv.DictWriter(f, list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    summary = {}
    say(f"\n  {'variant':<40}{'rounds':>7}{'rounds broken':>15}{'worst oversell':>16}{'duplicate enrolments':>22}")
    for variant, label in (("unsafe", "without safeguard (read, then write)"), ("safe", "with safeguard (conditional update)")):
        r = [x for x in rows if x["variant"] == variant]
        broken = sum(1 for x in r if not x["rule_holds"])
        worst = max(x["oversold_by"] for x in r)
        dups = sum(x["duplicate_students"] for x in r)
        summary[variant] = {"rounds": len(r), "rounds_rule_broken": broken, "worst_oversell": worst, "duplicate_enrolments": dups}
        say(f"  {label:<40}{len(r):>7}{broken:>15}{worst:>16}{dups:>22}")
    with open(RESULTS / "d3_t3_summary.json", "w") as f:
        json.dump({"clients": a.clients, "seats": a.seats, "students": a.students, "rounds": a.rounds,
                   "variants": summary}, f, indent=1)
    if not a.keep:
        clients[0][C.DB_NAME]["t3_course"].drop()
        say("\ndropped the test collection t3_course (use --keep to keep it)")
    say("wrote results/d3_t3_rounds.csv and results/d3_t3_summary.json")


# ----------------------------------------------------------------------------------------- T4 (bonus)
def t4_run(a):
    """Bonus single point of failure test. One client writes through the router while the host stops
    the only mongos container and starts it again. Shows what the router outage looks like to a client."""
    cli = MongoClient(ROUTER, serverSelectionTimeoutMS=1500, connectTimeoutMS=1500, socketTimeoutMS=3000)
    coll = cli[C.DB_NAME].get_collection("t4_probe", write_concern=CRITICAL)
    t0 = time.time()
    rows = []
    sec = collections.defaultdict(lambda: [0, 0])
    say(f"T4 ROUTER TEST RUNNING start={time.strftime('%H:%M:%S')} duration={a.duration}s (one client, w=majority j=true)")
    seq = 0
    shown = 0
    while time.time() - t0 < a.duration:
        seq += 1
        ok = 1
        try:
            coll.insert_one({"seq": seq, "run": a.run})
        except PyMongoError:
            ok = 0
            time.sleep(0.2)
        now = time.time() - t0
        rows.append((round(now, 3), ok))
        sec[int(now)][0 if ok else 1] += 1
        while shown < int(now):
            say(f"  t={shown + 1:3d}s   acknowledged {sec[shown][0]:4d}   failed {sec[shown][1]:4d}")
            shown += 1
    fails = [t for t, ok in rows if not ok]
    oks = [t for t, ok in rows if ok]
    say("")
    if not fails:
        say("RESULT: no write failed, so the router was not stopped during the test.")
    else:
        first_fail, last_fail = fails[0], fails[-1]
        back = [t for t in oks if t > last_fail]
        say(f"RESULT: writes failed from t={first_fail:.1f}s to t={last_fail:.1f}s ({last_fail - first_fail:.1f} s without service); "
            f"first acknowledged write after that at t={back[0]:.1f}s." if back else
            f"RESULT: writes failed from t={first_fail:.1f}s and had not recovered by the end of the test.")
    say(f"acknowledged {len(oks)}, failed {len(fails)}")
    cli2 = MongoClient(ROUTER, serverSelectionTimeoutMS=30000)
    cli2[C.DB_NAME]["t4_probe"].drop()
    say("dropped the test collection t4_probe")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("t1-run")
    p.add_argument("--run", required=True)
    p.add_argument("--duration", type=int, default=60)
    p.add_argument("--writers", type=int, default=2, help="writer streams per campus")
    p = sub.add_parser("t1-verify")
    p.add_argument("--run", required=True)
    p.add_argument("--keep", action="store_true")
    p = sub.add_parser("t2-verify")
    p.add_argument("--run", required=True)
    p.add_argument("--campus", choices=list(MEMBERS), required=True)
    p = sub.add_parser("t2-clean")
    p.add_argument("--campus", choices=list(MEMBERS), required=True)
    p = sub.add_parser("t4-run")
    p.add_argument("--run", default="T4")
    p.add_argument("--duration", type=int, default=40)
    p = sub.add_parser("t3")
    p.add_argument("--clients", type=int, default=40)
    p.add_argument("--seats", type=int, default=10)
    p.add_argument("--students", type=int, default=30)
    p.add_argument("--rounds", type=int, default=20)
    p.add_argument("--race-ms", type=float, default=5.0)
    p.add_argument("--keep", action="store_true")
    a = ap.parse_args()
    {"t1-run": t1_run, "t1-verify": t1_verify, "t2-verify": t2_verify, "t2-clean": t2_clean, "t3": t3, "t4-run": t4_run}[a.cmd](a)


if __name__ == "__main__":
    main()
