FROM python:3.12.9-slim-bookworm
COPY --from=ghcr.io/astral-sh/uv:0.6.14 /uv /usr/local/bin/uv
WORKDIR /app
COPY services/anomaly-detection/pyproject.toml services/anomaly-detection/uv.lock ./
RUN uv sync --frozen --no-dev
COPY services/anomaly-detection/detector ./detector
COPY packages/contracts/v1 /contracts
ENV CONTRACTS_DIR=/contracts PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "detector"]
CMD ["run"]
