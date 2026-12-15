FROM python:3.11-slim
RUN pip install --no-cache-dir kafka-python==2.0.2 requests==2.32.3
WORKDIR /app
COPY producer_rte.py .
CMD ["python", "-u", "producer_rte.py"]
