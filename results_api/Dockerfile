FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY __main__.py results_api/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "results_api"]
