# Use an official lightweight Python image
FROM python:3.11-slim

LABEL org.opencontainers.image.source="https://example.com/heartbeat-monitor"

ENV PYTHONUNBUFFERED=1 \
    POETRY_VIRTUALENVS_CREATE=false

WORKDIR /app

# Install system deps
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
     build-essential \
     libpq-dev \
     ca-certificates \
     gcc \
     netcat-openbsd \
 && rm -rf /var/lib/apt/lists/*

# Create a non-root user
RUN adduser --disabled-password --gecos "" appuser && chown -R appuser:appuser /app

# Copy requirements and install dependencies
COPY requirements.txt /app/
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /app/requirements.txt

# Copy application code
COPY --chown=appuser:appuser . /app

USER appuser

CMD ["python", "-m", "app.main", "--role", "producer"]
