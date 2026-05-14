FROM python:3.11-slim
WORKDIR /app
RUN pip install redis
COPY detector.py .
CMD ["python", "detector.py"]