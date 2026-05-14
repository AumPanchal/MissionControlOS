FROM python:3.11-slim
WORKDIR /app
RUN pip install redis fastapi uvicorn
COPY main.py .
COPY static ./static
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]