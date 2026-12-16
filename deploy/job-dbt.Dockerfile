# The job image for dbt runs: airforge/job-base plus git, dbt Core 1.x and the
# PostgreSQL, ClickHouse and BigQuery adapters. A dbt fleet sets
# WORKER_JOB_IMAGE to this image; everything else about a run (read-only root,
# /work, the 256 MB /tmp, the caps, the uid) is the worker's, unchanged.
#
#   docker build -t airforge/job-base:latest -f deploy/job-base.Dockerfile deploy
#   docker build -t airforge/job-dbt:latest  -f deploy/job-dbt.Dockerfile  deploy
#
# `sudo bash deploy/install.sh --with-dbt` builds it right after the base image
# (passing --build-arg BASE=airforge/job-base:latest) for the dbt fleet: a
# second deployment of this worker, configured by worker-dbt.env.example and run
# by airforge-worker-dbt.service (DEPLOY.md, "A dbt worker fleet"). A dbt run's
# only file is the backend's dbt_runner.py, which downloads the project and
# starts `dbt` as a command. Measured in the sandbox (docs/plans/dbt-support.md
# in the backend, stage 0): about 200 MB peak for a small project, and nothing
# written outside /work and /tmp. An AirForge release builds it on its own
# job-base (the console's scripts/release-images.sh), and the console runs it
# through `python -m dbt_fleets` in its worker-dbt service.
ARG BASE=airforge/job-base:latest
FROM ${BASE}

# git: `dbt deps` fetches git packages (public, over https; no ssh client and no
# credentials, on purpose).
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# dbt lives in its own virtualenv so its pins (protobuf, google-cloud-*,
# clickhouse-connect) never move the packages pipeline code and the cached
# dependency layers were built against. The runner starts dbt as a command
# (`dbt` is on PATH); nothing imports it. Versions checked on dbt's pages and
# PyPI on 2026-12-01: dbt-core 1.12.7 is the latest 1.x (1.13 is beta).
# dbt-clickhouse caps dbt-adapters below 1.25; the three agree on 1.24.6.
ARG DBT_CORE=1.12.7
ARG DBT_POSTGRES=1.11.0
ARG DBT_CLICKHOUSE=1.10.4
ARG DBT_BIGQUERY=1.12.4
RUN uv venv /opt/dbt --python /usr/local/bin/python3 \
    && uv pip install --python /opt/dbt/bin/python --no-cache \
        "dbt-core==${DBT_CORE}" \
        "dbt-postgres==${DBT_POSTGRES}" \
        "dbt-clickhouse==${DBT_CLICKHOUSE}" \
        "dbt-bigquery==${DBT_BIGQUERY}" \
    && ln -s /opt/dbt/bin/dbt /usr/local/bin/dbt \
    && chmod -R a+rX /opt/dbt \
    && dbt --version

# A job runs as an arbitrary uid with HOME=/tmp and a read-only root: dbt must
# not phone home, and must not look for a version update.
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DBT_VERSION_CHECK=false

# The worker supplies the exact command and --user per run; no entrypoint here.
