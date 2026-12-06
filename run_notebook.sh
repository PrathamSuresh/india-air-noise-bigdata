#!/usr/bin/env bash
# Convert notebooks/py/<name>.py (jupytext percent format) to notebooks/<name>.ipynb and execute it
# inside the spark container, saving outputs into the notebook.
# Usage (from the host):  docker compose exec spark bash run_notebook.sh 01_ingest
set -euo pipefail
name="$1"
cd /home/jovyan/work
rm -rf data/_spark_tmp/*   # leftovers of a crashed run
jupytext --to ipynb --output "notebooks/${name}.ipynb" "notebooks/py/${name}.py"
jupyter nbconvert --to notebook --execute --inplace \
  --ExecutePreprocessor.timeout=-1 --ExecutePreprocessor.kernel_name=python3 \
  "notebooks/${name}.ipynb"
echo "OK ${name}"
