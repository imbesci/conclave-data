# One image for every data service; the Helm chart picks the command per Deployment.
# Build from the folder that holds both repos, because the shared contracts come from conclave-core:
#   docker build -f conclave-data/Dockerfile -t conclave-data .
FROM python:3.13-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1
WORKDIR /src/conclave-data
COPY conclave-core/packages /src/conclave-core/packages
COPY conclave-core/services /src/conclave-core/services
COPY conclave-data/pyproject.toml conclave-data/uv.lock ./
COPY conclave-data/packages packages
COPY conclave-data/services services
COPY conclave-data/seed seed
RUN uv sync --frozen --no-default-groups --all-packages --no-editable

FROM python:3.13-slim
RUN useradd --uid 10001 --create-home conclave
COPY --from=build --chown=conclave /src/conclave-data/.venv /app/.venv
COPY --from=build --chown=conclave /src/conclave-data/seed /app/seed
WORKDIR /app
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 HOST=0.0.0.0 CONCLAVE_SEED_DIR=/app/seed CRM_DATA=/app/seed/crm.json
USER 10001
EXPOSE 8080
CMD ["store1-mcp"]
