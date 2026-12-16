FROM ghcr.io/astral-sh/uv:0.13.7 AS uv
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 UV_NO_CACHE=1
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev
COPY warehouse_ai ./warehouse_ai
USER 10001:10001
EXPOSE 8000
CMD ["/app/.venv/bin/uvicorn", "warehouse_ai.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
