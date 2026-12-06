"""Constants shared by the generator, the load script and the verifier.

Dataset sizes follow the Riphah project brief: STUDENT 30,000, COURSE 900, FACULTY 1,200,
ENROLL 240,000, with campus shares Main 50%, Lahore 30%, Faisalabad 20%.
"""

DB_NAME = "riphah"

# Connection strings as seen from inside the Compose network.
TARGETS = {
    "baseline": "mongodb://baseline:27017",
    "cluster": "mongodb://mongos:27017",
}

CAMPUSES = ("M", "L", "F")

N_STUDENTS = 30000
N_COURSES = 900
N_FACULTY = 1200
ENROLL_PER_STUDENT = 8            # 30,000 x 8 = 240,000 ENROLL rows
CROSS_CAMPUS_RATE = 0.05          # about 5% cross-campus electives (brief, section 3)

# Contiguous id ranges per campus (inclusive), so any client can derive the campus from an id.
STUDENT_RANGES = {"M": (1, 15000), "L": (15001, 24000), "F": (24001, 30000)}
COURSE_RANGES = {"M": (1, 450), "L": (451, 720), "F": (721, 900)}
FACULTY_RANGES = {"M": (1, 600), "L": (601, 960), "F": (961, 1200)}

PROGRAMS = ["BSCS", "BSSE", "BSAI", "BSEE", "BBA", "BSMath", "BSPsychology", "LLB"]
STATUSES = ["Active", "Graduated", "Suspended"]
STATUS_WEIGHTS = [75, 20, 5]
SEMESTERS = ["2025-Fall", "2026-Spring", "2026-Fall"]
GRADES = ["A", "A-", "B+", "B", "B-", "C+", "C", "D", "F"]
DEPTS = ["Computer Science", "Software Engineering", "Electrical Engineering",
         "Business", "Mathematics", "Psychology", "Law"]


def campus_of(x, ranges):
    for campus, (lo, hi) in ranges.items():
        if lo <= x <= hi:
            return campus
    raise ValueError(x)


def campus_of_sid(sid):
    return campus_of(sid, STUDENT_RANGES)


def campus_of_cid(cid):
    return campus_of(cid, COURSE_RANGES)


def campus_of_fid(fid):
    return campus_of(fid, FACULTY_RANGES)


def random_course(rng, campus, cross_rate=CROSS_CAMPUS_RATE):
    """A course at the student's own campus, or (with probability cross_rate) at another campus."""
    if rng.random() < cross_rate:
        other = rng.choice([c for c in CAMPUSES if c != campus])
        lo, hi = COURSE_RANGES[other]
    else:
        lo, hi = COURSE_RANGES[campus]
    return rng.randint(lo, hi)


# Indexes created on both the baseline and the cluster so both run the same query plans.
# (campus, sid), (campus, cid) and (site, fid) are the shard-key indexes in the cluster.
INDEXES = {
    "students": [
        ([("campus", 1), ("sid", 1)], {"unique": True}),
        ([("campus", 1), ("cgpa", 1)], {}),
        ([("status", 1), ("program", 1)], {}),
    ],
    "enrollments": [
        ([("campus", 1), ("sid", 1)], {}),
        ([("cid", 1)], {}),
        ([("campus", 1), ("sid", 1), ("cid", 1), ("semester", 1)], {"unique": True}),
    ],
    "courses": [
        ([("campus", 1), ("cid", 1)], {"unique": True}),
    ],
    "faculty_public": [
        ([("site", 1), ("fid", 1)], {"unique": True}),
    ],
    "faculty_payroll": [
        ([("fid", 1)], {"unique": True}),
    ],
}

EXPECTED_COUNTS = {
    "students": N_STUDENTS,
    "enrollments": N_STUDENTS * ENROLL_PER_STUDENT,
    "courses": N_COURSES,
    "faculty_public": N_FACULTY * 3,     # one full copy per campus
    "faculty_payroll": N_FACULTY,
}
