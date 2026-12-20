FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY jobqueue ./jobqueue
ENV PYTHONUNBUFFERED=1
# Default command = the API. docker-compose overrides it for worker/scheduler.
CMD ["uvicorn", "jobqueue.api:app", "--host", "0.0.0.0", "--port", "8000"]
