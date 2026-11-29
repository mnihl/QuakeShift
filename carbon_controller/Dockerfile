FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py carbon_controller/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "carbon_controller"]
