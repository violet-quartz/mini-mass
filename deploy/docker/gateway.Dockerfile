FROM python:3.14-slim

WORKDIR /app
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

# Reuse this layer when only application code changes.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-cache

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

COPY tokenizers/ ./tokenizers/
COPY chat_protocol.py runtime_monitor.py streaming_response.py tokenizer_utils.py ./
COPY gateway/ ./gateway/

EXPOSE 8003
CMD ["python", "-m", "uvicorn", "gateway.gateway:app", "--host", "0.0.0.0", "--port", "8003"]
