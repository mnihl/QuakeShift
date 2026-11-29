FROM python:3.11-slim

WORKDIR /app
COPY ingestor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY scripts/download_replay.py scripts/download_replay.py
COPY ingestor/*.py ingestor/
RUN python scripts/download_replay.py && python scripts/download_replay.py tyrol
ARG QUIET_REPLAY=false
RUN if [ "$QUIET_REPLAY" = true ]; then python scripts/download_replay.py tyrol_quiet; fi

ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "ingestor.send"]
