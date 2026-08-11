FROM python:3.12-slim

WORKDIR /app

# Install deps first so Docker caches this layer between code changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingestion/ ingestion/
COPY sentiment/ sentiment/
COPY api/ api/

# Default command is overridden per-service in docker-compose.yml
CMD ["uvicorn", "api.server:app", "--host", "0.0.0.0", "--port", "8000"]