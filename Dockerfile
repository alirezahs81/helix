FROM python:3.12-slim AS builder

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY examples ./examples

RUN pip install --no-cache-dir --prefix=/install .

FROM python:3.12-slim

WORKDIR /app
COPY --from=builder /install /usr/local
COPY src ./src
COPY examples ./examples
COPY mkdocs.yml ./mkdocs.yml
COPY docs ./docs

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/examples/bank_account

EXPOSE 8000

CMD ["uvicorn", "helix.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
