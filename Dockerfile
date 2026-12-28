FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LAKEHOUSE_DATA_DIR=/data

COPY pyproject.toml README.md ./
COPY contracts ./contracts
COPY dbt ./dbt
COPY src ./src

RUN pip install --no-cache-dir . \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin lakectl \
    && mkdir -p /data \
    && chown -R lakectl:lakectl /app /data

USER lakectl

CMD ["lakectl", "eval"]
