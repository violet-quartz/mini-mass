FROM python:3.14-slim

WORKDIR /app
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-cache

ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1

COPY tokenizers/ ./tokenizers/
COPY chat_protocol.py runtime_monitor.py streaming_response.py tokenizer_utils.py ./
COPY mock_engine/ ./mock_engine/

EXPOSE 8002

CMD ["python", "-m", "uvicorn", "mock_engine.mock_engine:app", "--host", "0.0.0.0", "--port", "8002"]