# Images of the payments service (spec §8.1, implementation plan task 1.1).
#
#   base       Python, the unprivileged user, common environment
#   build      uv and the locked runtime virtualenv (never shipped)
#   runtime    API, migrations and worker; one image, different commands
#   qa         linters, type checks, all test suites, reports
#   mock       webhook receiver for the demo profile and the test stack
#   bootstrap  one-shot secret generator, standard library only
#
# Base image and uv are pinned by version and digest/hash (spec §2.1). To bump: pull the new tag,
# take `docker image inspect --format '{{index .RepoDigests 0}}'`, and update tag and digest
# together. The file builds with BuildKit and with the classic builder alike.

ARG PYTHON_IMAGE=python:3.14.11-slim-trixie@sha256:03d49e06b761277805c529646a538515c22d7b1e2240fc62b704b0e027a2ae2e

# ---------------------------------------------------------------------------------------------
FROM ${PYTHON_IMAGE} AS base

# Fixed ids: compose runs every service with this uid, and the secret files written by the
# bootstrap service belong to it (they are 0600).
ARG APP_UID=10001
ARG APP_GID=10001

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONFAULTHANDLER=1

# No package installer in the shipped images; the build stage brings its own (venv + uv).
RUN python -m pip uninstall --yes --quiet --disable-pip-version-check pip \
 && groupadd --system --gid "${APP_GID}" app \
 && useradd --system --uid "${APP_UID}" --gid app --no-create-home \
        --home-dir /nonexistent --shell /usr/sbin/nologin app

WORKDIR /app

# ---------------------------------------------------------------------------------------------
FROM base AS build

ARG UV_VERSION=0.11.11
ARG UV_SHA256_AMD64=d5b9f31dab557b5ee4257d8c6ba2608a63c7278537cb0cd102cf6fc518e3fb5c
ARG UV_SHA256_ARM64=8e8faf2e5b3517155fd18e509b19b21135247d43b7fb9a8d61a44a53118d5ab7

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

# uv itself comes from PyPI as a wheel checked against the pinned hashes.
RUN python -m venv /opt/uv \
 && printf 'uv==%s --hash=sha256:%s --hash=sha256:%s\n' \
        "${UV_VERSION}" "${UV_SHA256_AMD64}" "${UV_SHA256_ARM64}" > /tmp/uv-requirements.txt \
 && /opt/uv/bin/pip install --require-hashes --only-binary=:all: -r /tmp/uv-requirements.txt \
 && rm /tmp/uv-requirements.txt

ENV PATH=/opt/uv/bin:${PATH} \
    UV_FROZEN=1 \
    UV_NO_CACHE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/local/bin/python3 \
    UV_PROJECT_ENVIRONMENT=/opt/venv

COPY pyproject.toml uv.lock ./

# Only the locked runtime dependencies, wheels only: no compiler is needed or present. The
# project itself is not installed; its sources go to /app/src (PYTHONPATH), so no build backend
# is fetched outside the lock file.
RUN uv sync --frozen --no-dev --no-install-project --no-build

COPY src ./src
RUN python -m compileall -q -j 0 --invalidation-mode checked-hash src

# ---------------------------------------------------------------------------------------------
FROM base AS runtime

ENV PATH=/opt/venv/bin:${PATH} \
    VIRTUAL_ENV=/opt/venv \
    PYTHONPATH=/app/src

COPY --from=build /opt/venv /opt/venv
COPY --from=build /app/src ./src
# Alembic environment and revisions for the one-shot `migrate` service.
COPY migrations ./migrations
RUN python -m compileall -q -j 0 --invalidation-mode checked-hash migrations

USER app
# The command depends on the service (compose.yaml): API, migrations or worker.
CMD ["python", "-c", "raise SystemExit('choose a command: see compose.yaml')"]

# ---------------------------------------------------------------------------------------------
FROM base AS mock

ENV PATH=/opt/venv/bin:${PATH} \
    VIRTUAL_ENV=/opt/venv \
    PYTHONPATH=/app/src:/app/mock \
    MOCK_DB_PATH=/data/mock.sqlite3

COPY --from=build /opt/venv /opt/venv
COPY --from=build /app/src ./src
COPY mock ./mock
# /data is the mount point of the mock's own volume; a fresh named volume inherits the owner.
RUN python -m compileall -q -j 0 --invalidation-mode checked-hash mock \
 && install -d -o app -g app -m 0700 /data

USER app
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=5 \
    CMD ["python", "-m", "webhook_mock.cli", "health"]
CMD ["python", "-m", "webhook_mock"]

# ---------------------------------------------------------------------------------------------
FROM build AS qa

# Everything the checks need, dev tools included. The context is filtered by .dockerignore:
# no secrets, caches, reports or VCS data.
RUN uv sync --frozen --all-groups --no-install-project --no-build \
 && printf '/app/src\n' > "$(/opt/venv/bin/python -c 'import sysconfig; print(sysconfig.get_path("purelib"))')/_payments_src.pth"
# The .pth puts src/ on the path of the venv itself, as the editable install of a checkout
# does: a child started in isolated mode (-I) or with an environment of its own (PYTHONPATH
# replaced or dropped) still imports `payments`, like on a developer machine.

ENV PATH=/opt/venv/bin:/opt/uv/bin:${PATH} \
    VIRTUAL_ENV=/opt/venv \
    PYTHONPATH=/app/src:/app/mock \
    ARTIFACTS_DIR=/app/artifacts \
    RUFF_CACHE_DIR=/tmp/ruff-cache \
    MYPY_CACHE_DIR=/tmp/mypy-cache

COPY . .
# The run directory (a bind mount in compose); `check` and `all` expect it empty.
RUN install -d -o app -g app -m 0755 /app/artifacts

USER app
# Runs from the project root (/app), the same for every step: coverage maps paths against it.
# `docker compose run --rm qa check|unit|test|e2e|mutation|coverage-gate|all`.
ENTRYPOINT ["python", "-m", "payments.tools.qa"]
CMD ["--help"]

# ---------------------------------------------------------------------------------------------
FROM base AS bootstrap

COPY tools/bootstrap.py tools/bootstrap-entrypoint.sh /opt/bootstrap/
RUN chmod 0755 /opt/bootstrap/bootstrap-entrypoint.sh \
 && chmod 0644 /opt/bootstrap/bootstrap.py

# Starts as root only to hand the bind-mounted secrets directory to the app user; the generator
# itself runs as `app` (see tools/bootstrap-entrypoint.sh).
USER root
ENTRYPOINT ["/opt/bootstrap/bootstrap-entrypoint.sh"]
CMD ["--dir", "/secrets"]
