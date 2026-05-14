FROM python:3.11-slim
WORKDIR /app
RUN pip install redis
COPY ingestor.py .
CMD ["python", "ingestor.py"]