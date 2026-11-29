FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY __init__.py __main__.py carbon_signal/
COPY scenarios/ carbon_signal/scenarios/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "carbon_signal"]
