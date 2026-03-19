FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY langfuse_retention.py /app/langfuse_retention.py

ENTRYPOINT ["python", "/app/langfuse_retention.py"]
