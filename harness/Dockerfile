# syntax=docker/dockerfile:1.7
# Probe agent image (ECS Fargate, linux/arm64 to match the task definition's runtime_platform).
# Build: scripts/build-push.sh (tags :<git sha> and :latest, bakes the SHA into SQLLB_HARNESS_VERSION).
FROM python:3.12-slim AS build
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
COPY --from=ghcr.io/astral-sh/uv:0.13.5 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
# Dependencies only, straight from the lockfile's pinned URLs (no index or build backend needed). The package
# itself is plain source on PYTHONPATH.
RUN uv sync --frozen --no-dev --no-install-project

FROM python:3.12-slim
ARG HARNESS_VERSION=unknown
ENV SQLLB_HARNESS_VERSION=${HARNESS_VERSION} \
    PATH=/app/.venv/bin:${PATH} \
    PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1
RUN useradd --uid 10001 --create-home probe
COPY --from=build /app/.venv /app/.venv
COPY src /app/src
USER probe
WORKDIR /home/probe
ENTRYPOINT ["python", "-m", "sqllb_bench"]
CMD ["--help"]
