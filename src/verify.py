#!/usr/bin/env python3
"""Checks that the cluster really implements the fragmentation design:
document counts, data per shard, campus purity per shard (read directly from each shard),
and whether Q2 / Q3 are routed to one shard or to all shards.

    python src/verify.py
"""
from pymongo import MongoClient

import common as C

SHARDS = [
    ("shardMain", "M", "m1:27018,m2:27018,m3:27018"),
    ("shardLahore", "L", "l1:27018,l2:27018,l3:27018"),
    ("shardFaisalabad", "F", "f1:27018,f2:27018,f3:27018"),
]
CAMPUS_FIELD = {"students": "campus", "enrollments": "campus", "courses": "campus", "faculty_public": "site"}


def main():
    client = MongoClient(C.TARGETS["cluster"], serverSelectionTimeoutMS=20000)
    db = client[C.DB_NAME]
    problems = 0

    print("1. Total documents")
    for name, expected in C.EXPECTED_COUNTS.items():
        got = db[name].count_documents({})
        ok = got == expected
        problems += not ok
        print(f"   {name:16s} {got:>8d} (expected {expected}) {'ok' if ok else 'MISMATCH'}")

    print("\n2. Documents per shard (from the shards themselves)")
    print(f"   {'collection':16s}" + "".join(f"{s[0]:>18s}" for s in SHARDS))
    direct = {}
    for sname, campus, hosts in SHARDS:
        direct[sname] = MongoClient(f"mongodb://{hosts}/?replicaSet={sname}", serverSelectionTimeoutMS=20000)
    for name in C.EXPECTED_COUNTS:
        cells = []
        for sname, campus, hosts in SHARDS:
            cells.append(direct[sname][C.DB_NAME][name].count_documents({}))
        print(f"   {name:16s}" + "".join(f"{c:>18d}" for c in cells))

    print("\n3. Campus purity: documents on a shard that belong to another campus (must be 0)")
    for name, field in CAMPUS_FIELD.items():
        for sname, campus, hosts in SHARDS:
            stray = direct[sname][C.DB_NAME][name].count_documents({field: {"$ne": campus}})
            problems += stray != 0
            print(f"   {name:16s} on {sname:16s} stray={stray}")
    payroll_elsewhere = sum(direct[s][C.DB_NAME]["faculty_payroll"].count_documents({})
                            for s, c, h in SHARDS if s != "shardMain")
    problems += payroll_elsewhere != 0
    print(f"   faculty_payroll outside Main: {payroll_elsewhere} (must be 0)")

    print("\n4. Query routing (explain). Local queries must reach exactly one shard.")
    probes = [
        ("Q2 student schedule (campus + sid)", "enrollments", {"campus": "L", "sid": 15500}, 1),
        ("Q4 faculty directory at Lahore (site)", "faculty_public", {"site": "L"}, 1),
        ("Q4 faculty directory at Faisalabad (site)", "faculty_public", {"site": "F"}, 1),
        ("Q1 low CGPA at Faisalabad (campus prefix)", "students", {"campus": "F", "cgpa": {"$lt": 2.0}}, 1),
        ("Q3 course roster (cid only)", "enrollments", {"cid": 5}, 3),
    ]
    for label, coll, flt, want in probes:
        try:
            plan = db.command({"explain": {"find": coll, "filter": flt}, "verbosity": "queryPlanner"})
            win = plan["queryPlanner"]["winningPlan"]
            names = [sh.get("shardName") for sh in win.get("shards", [])]
            ok = len(names) == want
            problems += not ok
            print(f"   {label:44s} {win.get('stage'):13s} shards={len(names)} ({', '.join(map(str, names))}) "
                  f"{'ok' if ok else 'EXPECTED ' + str(want)}")
        except Exception as exc:
            problems += 1
            print(f"   {label:44s} explain failed: {exc!r}"[:170])

    print("\nRESULT:", "all checks passed" if problems == 0 else f"{problems} problem(s) found")
    raise SystemExit(0 if problems == 0 else 1)


if __name__ == "__main__":
    main()
