#!/usr/bin/env python3
"""Deterministic data generator and loader.

The same seed always produces the same data, so the single node baseline and the sharded
cluster are loaded with identical content (about 275,700 documents).

Usage (inside the loadgen container):
    python src/generate.py --target baseline --reset
    python src/generate.py --target cluster  --reset
"""
import argparse
import random
import time

from pymongo import MongoClient, WriteConcern

import common as C

FIRST = ["Ali", "Ahmed", "Fatima", "Ayesha", "Hassan", "Hira", "Usman", "Zainab",
         "Bilal", "Maryam", "Omar", "Sana", "Hamza", "Noor", "Talha", "Iqra"]
LAST = ["Khan", "Malik", "Raza", "Shah", "Butt", "Qureshi", "Siddiqui", "Chaudhry",
        "Ansari", "Mirza", "Hussain", "Sheikh"]


def person_name(rng):
    return f"{rng.choice(FIRST)} {rng.choice(LAST)}"


def gen_students(seed):
    rng = random.Random(f"{seed}-students")
    for sid in range(1, C.N_STUDENTS + 1):
        cgpa = min(4.0, max(0.0, round(rng.gauss(2.9, 0.6), 2)))
        yield {
            "sid": sid,
            "name": person_name(rng),
            "program": rng.choice(C.PROGRAMS),
            "campus": C.campus_of_sid(sid),
            "cgpa": cgpa,
            "status": rng.choices(C.STATUSES, C.STATUS_WEIGHTS)[0],
        }


def gen_enrollments(seed):
    """Derived fragmentation: every ENROLL row carries the campus of its student."""
    rng = random.Random(f"{seed}-enrollments")
    for sid in range(1, C.N_STUDENTS + 1):
        campus = C.campus_of_sid(sid)
        chosen = set()
        while len(chosen) < C.ENROLL_PER_STUDENT:
            chosen.add(C.random_course(rng, campus))
        for cid in sorted(chosen):
            yield {
                "campus": campus,
                "sid": sid,
                "cid": cid,
                "semester": rng.choice(C.SEMESTERS),
                "grade": rng.choice(C.GRADES),
            }


def gen_courses(seed):
    rng = random.Random(f"{seed}-courses")
    for cid in range(1, C.N_COURSES + 1):
        yield {
            "cid": cid,
            "title": f"Course {cid}",
            "credits": rng.choice([2, 3, 4]),
            "dept": rng.choice(C.DEPTS),
            "campus": C.campus_of_cid(cid),
        }


def gen_faculty(seed):
    """Returns (public rows, payroll rows). FACULTY is split vertically.
    FACULTY_PUBLIC is stored three times (site M, L, F) so each campus has a local copy."""
    rng = random.Random(f"{seed}-faculty")
    public, payroll = [], []
    for fid in range(1, C.N_FACULTY + 1):
        name = person_name(rng)
        dept = rng.choice(C.DEPTS)
        campus = C.campus_of_fid(fid)
        phone = f"+92-3{rng.randint(0, 4)}{rng.randint(0, 9)}-{rng.randint(1000000, 9999999)}"
        email = f"faculty{fid}@riphah.example"
        for site in C.CAMPUSES:
            public.append({"site": site, "fid": fid, "name": name, "dept": dept,
                           "campus": campus, "phone": phone, "email": email})
        payroll.append({"fid": fid, "name": name,
                        "salary": rng.randint(60, 400) * 1000,
                        "bankAccount": "PK00FAKE" + "".join(str(rng.randint(0, 9)) for _ in range(16))})
    return public, payroll


def insert_all(coll, docs, batch=5000):
    buf, total = [], 0
    for d in docs:
        buf.append(d)
        if len(buf) >= batch:
            coll.insert_many(buf, ordered=False)
            total += len(buf)
            buf = []
    if buf:
        coll.insert_many(buf, ordered=False)
        total += len(buf)
    return total


def ensure_indexes(db):
    for name, specs in C.INDEXES.items():
        for keys, opts in specs:
            db[name].create_index(keys, **opts)


def load(db, seed=42, reset=False, log=print):
    """Load the whole dataset into db. Bulk loading uses w=1 for speed; the benchmark itself
    uses w=majority for its writes."""
    wc = WriteConcern(w=1)
    colls = {n: db.get_collection(n, write_concern=wc) for n in C.EXPECTED_COUNTS}
    if reset:
        for n, c in colls.items():
            c.delete_many({})
        log("existing documents removed")
    public, payroll = gen_faculty(seed)
    plan = [
        ("courses", gen_courses(seed)),
        ("faculty_payroll", payroll),
        ("faculty_public", public),
        ("students", gen_students(seed)),
        ("enrollments", gen_enrollments(seed)),
    ]
    for name, docs in plan:
        t = time.time()
        n = insert_all(colls[name], docs)
        log(f"{name:16s} {n:>8d} documents in {time.time() - t:5.1f}s")
    t = time.time()
    ensure_indexes(db)
    log(f"indexes created in {time.time() - t:.1f}s")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", choices=list(C.TARGETS), default="baseline")
    ap.add_argument("--uri", help="override the connection string")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--reset", action="store_true", help="delete existing documents first")
    args = ap.parse_args()

    uri = args.uri or C.TARGETS[args.target]
    client = MongoClient(uri, serverSelectionTimeoutMS=20000)
    db = client[C.DB_NAME]
    client.admin.command("ping")
    print(f"target={args.target} uri={uri} seed={args.seed}")
    load(db, seed=args.seed, reset=args.reset)

    print("\ncounts (expected in brackets):")
    ok = True
    for name, expected in C.EXPECTED_COUNTS.items():
        got = db[name].count_documents({})
        flag = "ok" if got == expected else "MISMATCH"
        ok &= got == expected
        print(f"  {name:16s} {got:>8d} [{expected}] {flag}")
    total = sum(db[n].count_documents({}) for n in C.EXPECTED_COUNTS)
    print(f"total documents: {total}")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
