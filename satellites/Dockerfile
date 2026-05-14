FROM python:3.11-slim
WORKDIR /app
RUN pip install redis sgp4
COPY tracker.py .
CMD ["python", "tracker.py"]