FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    KRAWLR_CACHE_DIR=/cache KRAWLR_WORKER_TYPE=docker

RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 krawlr && mkdir -p /cache && chown krawlr:krawlr /cache

WORKDIR /worker
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY runner.py egress_bridge.py ./

USER krawlr
VOLUME ["/cache"]
ENTRYPOINT ["/usr/bin/tini", "--", "python", "runner.py"]
