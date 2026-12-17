FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY flows ./flows
COPY prefect.yaml .

CMD ["python", "-m", "flows.taxi_etl", "--month", "2024-01"]
