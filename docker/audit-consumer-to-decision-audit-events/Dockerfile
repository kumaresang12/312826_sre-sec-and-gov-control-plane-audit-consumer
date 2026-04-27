# Use official Python runtime as base image
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Set environment variables
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    procps \
    && rm -rf /var/lib/apt/lists/*

# Copy consumer-specific requirements first for better caching
COPY docker/audit-consumer-to-decision-audit-events/requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy existing application code and shared modules
COPY audit-consumer-to-decision-audit-events/app/ ./app/
COPY audit-consumer-to-decision-audit-events/config/ ./config/
COPY audit-consumer-to-decision-audit-events/data/ ./data/
COPY audit-consumer-to-decision-audit-events/service/ ./service/

# Create non-root user for security
RUN useradd -m -u 1000 appuser && \
    chown -R appuser:appuser /app

# Switch to non-root user
USER appuser


# Expose port
EXPOSE 8000

# Health check for consumer process
HEALTHCHECK --interval=30s --timeout=10s --start-period=40s --retries=3 \
  CMD pgrep -f "python.*app.main" || exit 1

# Run the Kafka consumer application
CMD ["python", "-c", "from app.main import run; run()"]
