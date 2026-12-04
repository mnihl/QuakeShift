FROM python:3.11-slim

WORKDIR /app
COPY ingestor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY scripts/download_replay.py scripts/download_replay.py
RUN python scripts/download_replay.py && python scripts/download_replay.py tyrol
ARG QUIET_REPLAY=false
RUN if [ "$QUIET_REPLAY" = true ]; then python scripts/download_replay.py tyrol_quiet; fi
ARG SMALL_REPLAY=true
RUN if [ "$SMALL_REPLAY" = true ]; then \
    python scripts/download_replay.py tyrol_small && \
    python scripts/download_replay.py pillersee_25 && \
    python scripts/download_replay.py cagli; \
    fi
ARG EDGE_REPLAY=true
RUN if [ "$EDGE_REPLAY" = true ]; then python scripts/download_replay.py visso; fi

# Copy code after the downloads so code changes reuse the cached recordings.
COPY ingestor/*.py ingestor/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "ingestor.send"]
