FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless bash procps tini util-linux \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PYTHONPATH=/app SPARK_LOCAL_IP=127.0.0.1 HOME=/tmp
ENTRYPOINT ["/usr/bin/tini", "--", "/bin/sh", "/app/docker/spark/entrypoint.sh"]
CMD ["spark-submit", "--master", "local[2]", "pipeline.py", "--help"]
