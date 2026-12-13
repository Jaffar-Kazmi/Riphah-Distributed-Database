#!/usr/bin/env bash
# Deliverable 2 evidence. Runs inside the init container (see README).
# Output is shown on screen and saved to results/d2_evidence.txt.
set -euo pipefail
mongosh --quiet --host mongos --port 27017 --file /scripts/evidence.js 2>&1 | tee /results/d2_evidence.txt
