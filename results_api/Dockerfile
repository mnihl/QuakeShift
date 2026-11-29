FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py results_api/
COPY replay_results.json results_api/
COPY static/ results_api/static/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "results_api"]
