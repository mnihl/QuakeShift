FROM python:3.11-slim
WORKDIR /app
COPY evaluator/__main__.py evaluator/
COPY scripts/download_replay.py scripts/
COPY data/replay/emsc_reference.csv data/replay/
ENTRYPOINT ["python", "-m", "evaluator"]
