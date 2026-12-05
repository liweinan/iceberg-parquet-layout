#!/bin/bash
# Write the monolith, then the ~64MB layout, inside the already-running
# Spark container. Status goes to /out/spark_status.json before the first
# DROP TABLE so DuckDB waits instead of exiting on a missing metadata file.
set -euo pipefail
cd /opt/jobs
python3 -c 'from common import write_status; write_status("monolith", "pipeline starting")'
echo "[pipeline] monolith, then the 64MB layout"
/opt/spark/bin/spark-submit /opt/jobs/write_monolith.py
/opt/spark/bin/spark-submit /opt/jobs/rewrite_split.py
echo "[pipeline] both tables are ready. This container stays up."
