#!/usr/bin/env python3
"""Benchmark: the SAME workload and the SAME script for the single node baseline and the cluster.

Workload (100 operations, weights below). Reads follow the relative frequencies of Q1 to Q6 in the
project brief; writes model registration, which is what overloads the Main campus server today.

    45  Q2  one student's enrolled courses and grades        (read, shard key known)
    20  Q4  faculty directory page at one campus             (read, local copy)
     5  Q3  one course's class roster                        (read, all shards: cid is not in the shard key)
     3  Q1  students of one campus with CGPA < 2.0           (read)
     1  Q6  count of Active students per program             (aggregation, all shards)
     1  Q5  payroll report                                   (read, Main only)
    15  W1  enroll a student in a course                     (CRITICAL write, w=majority, j=true)
    10  W2  update a grade                                   (write, w=majority, j=true)

Each level runs for --warmup seconds (not recorded) and then --duration seconds (recorded),
with N client processes, each issuing operations back to back.

Usage:
    python src/bench.py --target baseline
    python src/bench.py --target cluster
    python src/bench.py --target cluster --clients 2 --duration 5 --warmup 2     (smoke test)
"""
import argparse
import csv
import multiprocessing as mp
import os
import random
import time
from array import array
from pathlib import Path

from pymongo import MongoClient, WriteConcern
from pymongo.errors import PyMongoError

import common as C

RESULTS_DIR = Path(__file__).resolve().parent.parent / "results"

# ----------------------------------------------------------------------------- operations


def q2_student_courses(db, ctx, rng):
    sid = rng.randint(1, C.N_STUDENTS)
    list(db.enrollments.find({"campus": C.campus_of_sid(sid), "sid": sid},
                             {"_id": 0, "cid": 1, "semester": 1, "grade": 1}))


def q4_faculty_directory(db, ctx, rng):
    site = rng.choice(C.CAMPUSES)
    list(db.faculty_public.find({"site": site}, {"_id": 0, "name": 1, "dept": 1, "email": 1}).limit(50))


def q3_course_roster(db, ctx, rng):
    cid = rng.randint(1, C.N_COURSES)
    list(db.enrollments.find({"cid": cid}, {"_id": 0, "sid": 1, "grade": 1}))


def q1_low_cgpa(db, ctx, rng):
    campus = rng.choice(C.CAMPUSES)
    list(db.students.find({"campus": campus, "cgpa": {"$lt": 2.0}},
                          {"_id": 0, "sid": 1, "name": 1, "cgpa": 1}).limit(100))


def q6_active_per_program(db, ctx, rng):
    list(db.students.aggregate([{"$match": {"status": "Active"}},
                                {"$group": {"_id": "$program", "n": {"$sum": 1}}}]))


def q5_payroll(db, ctx, rng):
    list(db.faculty_payroll.find({}, {"_id": 0, "name": 1, "salary": 1, "bankAccount": 1}).limit(50))


def w1_enroll(db, ctx, rng):
    """The critical operation: register a student for a course. Acknowledged only when a
    majority of the replica set members have it in their journal."""
    sid = rng.randint(1, C.N_STUDENTS)
    campus = C.campus_of_sid(sid)
    ctx["seq"] += 1
    ctx["enroll_w"].insert_one({
        "campus": campus, "sid": sid, "cid": C.random_course(rng, campus),
        # unique per client and per call, so the unique index never rejects a benchmark insert
        "semester": f"BENCH-{ctx['tag']}-{ctx['idx']}-{ctx['seq']}",
        "grade": None,
    })


def w2_update_grade(db, ctx, rng):
    sid = rng.randint(1, C.N_STUDENTS)
    ctx["enroll_w"].update_one({"campus": C.campus_of_sid(sid), "sid": sid},
                               {"$set": {"grade": rng.choice(C.GRADES)}})


MIX = [
    ("Q2_student_courses", 45, q2_student_courses),
    ("Q4_faculty_directory", 20, q4_faculty_directory),
    ("Q3_course_roster", 5, q3_course_roster),
    ("Q1_low_cgpa", 3, q1_low_cgpa),
    ("Q6_active_per_program", 1, q6_active_per_program),
    ("Q5_payroll_report", 1, q5_payroll),
    ("W1_enroll_student", 15, w1_enroll),
    ("W2_update_grade", 10, w2_update_grade),
]
OP_NAMES = [m[0] for m in MIX]
OP_WEIGHTS = [m[1] for m in MIX]
OP_FUNCS = [m[2] for m in MIX]
assert sum(OP_WEIGHTS) == 100


def make_ctx(db, tag, idx):
    wc = WriteConcern(w="majority", j=True)
    return {"enroll_w": db.get_collection("enrollments", write_concern=wc),
            "tag": tag, "idx": idx, "seq": 0}


# ----------------------------------------------------------------------------- worker process


def worker(idx, uri, seed, warmup, duration, tag, ready, go, t0v, out_q):
    last_error = None
    try:
        client = MongoClient(uri, maxPoolSize=1, serverSelectionTimeoutMS=15000)
        db = client[C.DB_NAME]
        client.admin.command("ping")
        ctx = make_ctx(db, tag, idx)
        rng = random.Random(f"{seed}-client-{idx}")
    except Exception as exc:  # report and let the parent abort
        ready.release()
        out_q.put((idx, array("d"), array("B"), 0, "connect failed: " + repr(exc)[:200]))
        return
    ready.release()
    go.wait()
    t0 = t0v.value
    time.sleep(max(0.0, t0 - time.time()))
    measure_from = t0 + warmup
    end = measure_from + duration
    lat, opi = array("d"), array("B")
    errors = 0
    n_ops = len(OP_FUNCS)
    while True:
        now = time.time()
        if now >= end:
            break
        i = rng.choices(range(n_ops), OP_WEIGHTS)[0]
        start = time.perf_counter()
        try:
            OP_FUNCS[i](db, ctx, rng)
            if now >= measure_from:
                lat.append((time.perf_counter() - start) * 1000.0)
                opi.append(i)
        except PyMongoError as exc:
            if now >= measure_from:
                errors += 1
                last_error = repr(exc)[:200]
    out_q.put((idx, lat, opi, errors, last_error))
    client.close()


# ----------------------------------------------------------------------------- parent


def percentile(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    k = (len(sorted_vals) - 1) * p / 100.0
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def run_level(uri, clients, seed, warmup, duration, tag):
    ctx = mp.get_context("spawn")
    ready, go = ctx.Semaphore(0), ctx.Event()
    t0v, out_q = ctx.Value("d", 0.0), ctx.Queue()
    procs = [ctx.Process(target=worker,
                         args=(i, uri, seed, warmup, duration, tag, ready, go, t0v, out_q))
             for i in range(clients)]
    for p in procs:
        p.start()
    for _ in range(clients):
        if not ready.acquire(timeout=120):
            raise RuntimeError("clients did not become ready within 120 s")
    t0v.value = time.time() + 1.0
    go.set()
    results = [out_q.get(timeout=warmup + duration + 180) for _ in range(clients)]
    for p in procs:
        p.join()

    all_lat, per_op = array("d"), {name: array("d") for name in OP_NAMES}
    errors, last_error = 0, None
    for _, lat, opi, err, msg in results:
        all_lat.extend(lat)
        for v, i in zip(lat, opi):
            per_op[OP_NAMES[i]].append(v)
        errors += err
        last_error = msg or last_error
    if last_error and not all_lat:
        raise RuntimeError(last_error)
    srt = sorted(all_lat)
    n = len(srt)
    summary = {
        "clients": clients, "duration_s": duration, "ops": n, "errors": errors,
        "throughput_ops_s": round(n / duration, 1),
        "avg_latency_ms": round(sum(srt) / n, 3) if n else float("nan"),
        "p95_latency_ms": round(percentile(srt, 95), 3),
    }
    rows = []
    for name in OP_NAMES:
        v = sorted(per_op[name])
        rows.append({"clients": clients, "operation": name, "count": len(v),
                     "avg_latency_ms": round(sum(v) / len(v), 3) if v else "",
                     "p95_latency_ms": round(percentile(v, 95), 3) if v else ""})
    return summary, rows, last_error


def cleanup(uri):
    """Remove the documents inserted by earlier benchmark levels so every level starts equal."""
    client = MongoClient(uri, serverSelectionTimeoutMS=20000)
    res = client[C.DB_NAME].enrollments.delete_many({"semester": {"$regex": "^BENCH-"}})
    client.close()
    return res.deleted_count


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", choices=list(C.TARGETS), default="baseline")
    ap.add_argument("--uri", help="override the connection string")
    ap.add_argument("--label", help="name used in the results files (default: target)")
    ap.add_argument("--clients", type=int, nargs="+", default=[1, 4, 8, 16])
    ap.add_argument("--duration", type=int, default=60, help="measured seconds per level")
    ap.add_argument("--warmup", type=int, default=5, help="unmeasured seconds per level")
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    uri = args.uri or C.TARGETS[args.target]
    label = args.label or args.target
    RESULTS_DIR.mkdir(exist_ok=True)
    tag = time.strftime("%H%M%S")

    probe = MongoClient(uri, serverSelectionTimeoutMS=20000)
    probe.admin.command("ping")
    docs = probe[C.DB_NAME].students.estimated_document_count()
    probe.close()
    if docs == 0:
        raise SystemExit("students collection is empty: run generate.py first")
    print(f"system={label} uri={uri} cpus={os.cpu_count()} warmup={args.warmup}s duration={args.duration}s")

    summ_path = RESULTS_DIR / f"{label}_results.csv"
    op_path = RESULTS_DIR / f"{label}_per_op.csv"
    summ_fields = ["system", "clients", "duration_s", "ops", "errors",
                   "throughput_ops_s", "avg_latency_ms", "p95_latency_ms"]
    op_fields = ["system", "clients", "operation", "count", "avg_latency_ms", "p95_latency_ms"]
    with open(summ_path, "w", newline="") as fs, open(op_path, "w", newline="") as fo:
        ws, wo = csv.DictWriter(fs, summ_fields), csv.DictWriter(fo, op_fields)
        ws.writeheader()
        wo.writeheader()
        print(f"{'clients':>7} {'ops':>8} {'errors':>6} {'ops/s':>9} {'avg ms':>9} {'p95 ms':>9}")
        for n in args.clients:
            removed = cleanup(uri)
            summary, rows, last_error = run_level(uri, n, args.seed, args.warmup, args.duration, tag)
            summary["system"] = label
            ws.writerow(summary)
            for r in rows:
                r["system"] = label
                wo.writerow(r)
            fs.flush()
            fo.flush()
            print(f"{n:>7} {summary['ops']:>8} {summary['errors']:>6} {summary['throughput_ops_s']:>9} "
                  f"{summary['avg_latency_ms']:>9} {summary['p95_latency_ms']:>9}"
                  + (f"   last error: {last_error}" if last_error else ""))
            time.sleep(3)
        print(f"removed {cleanup(uri)} benchmark documents at the end")
    print(f"wrote {summ_path} and {op_path}")


if __name__ == "__main__":
    main()
