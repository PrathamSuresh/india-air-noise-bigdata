# PROGRESS — overnight build log

## What Pratham needs to do in the morning
_(updated at the end of the run)_

## Status by stage
| Stage | Status | Notes |
|---|---|---|
| 0. Docker (spark + mongo) | in progress | |

## Machine facts found at start (2026-12-06, ~02:00)
- Docker Desktop: 8 CPUs, **8 GB RAM** for the WSL VM (half of the 16 GB laptop) → `spark.driver.memory = 4g`
  (spec says "half the RAM", but the container can only use what Docker's VM has; 4g leaves room for Python workers + MongoDB).
- Host had only ~2.5 GB RAM free and **~20 GB free disk on C:** → disk is the main constraint.

## Data sources
| # | Source | Status | Rows | Size on disk | Years |
|---|---|---|---|---|---|

## Problems and fixes
