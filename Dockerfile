FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt

COPY gateway ./gateway
COPY stubs ./stubs
COPY config ./config
COPY tests ./tests
COPY perf ./perf
COPY pytest.ini ./

CMD ["uvicorn", "gateway.main:app", "--host", "0.0.0.0", "--port", "8000"]
