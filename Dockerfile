FROM python:3.11-slim

WORKDIR /app

# Install system dependencies required by pyiceberg / git
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*

# Copy project metadata first for Docker layer caching
COPY pyproject.toml .
COPY ingestion/ ingestion/
COPY governance/ governance/
COPY dbt/ dbt/

# Install the ingestion package and its runtime dependencies
RUN pip install --no-cache-dir ".[iceberg]"

# Default entrypoint (overridden per Cloud Run Job command)
ENTRYPOINT ["python", "-m", "ingestion.cli"]
