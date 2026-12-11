FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN python -m pip install --no-cache-dir --upgrade "pip>=26.3.1" "setuptools>=84.1.0" && \
    pip install --no-cache-dir psycopg2-binary==2.9.13

COPY metabase/setup_metabase.py /app/setup_metabase.py

RUN groupadd --gid 10003 metabaseprov && \
    useradd --uid 10003 --gid 10003 --create-home metabaseprov && \
    chown -R metabaseprov:metabaseprov /app

USER 10003

CMD ["python", "/app/setup_metabase.py", "--wait-seconds", "120"]
