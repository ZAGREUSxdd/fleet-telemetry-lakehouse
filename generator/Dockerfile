FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY produce_telemetry.py .
CMD ["python", "-u", "produce_telemetry.py"]