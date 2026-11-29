FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch==2.15.0+cpu \
    && pip install --no-cache-dir -r requirements.txt

ENV SEISBENCH_CACHE_ROOT=/opt/seisbench
RUN python -c "import seisbench.models as sbm; sbm.PhaseNet.from_pretrained('instance', version_str='2'); sbm.EQTransformer.from_pretrained('instance', version_str='2')"

COPY *.py pickers/
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "pickers.worker"]
