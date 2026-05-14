FROM python:3.11-slim
WORKDIR /app
RUN pip install redis
COPY swarm.py .
CMD ["python", "swarm.py"]