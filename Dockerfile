FROM python:3.12-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    curl \
    ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Copy requirements first for better caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Create directories
RUN mkdir -p config data logs results

# Set environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    MODE=unified \
    LOG_LEVEL=INFO \
    RAY_DISABLE_DOCKER_CPU_WARNING=1

# Expose ports
EXPOSE 8000 8265 9090

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD curl -f http://localhost:8000/health || exit 1

# Default command
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && curl -fsSL -o /tmp/kubectl "https://dl.k8s.io/release/$(curl -fsSL https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl" \
    && install -o root -g root -m 0755 /tmp/kubectl /usr/local/bin/kubectl \
    && rm -f /tmp/kubectl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Create a non-root runtime user and grant it ownership of the application.
RUN addgroup --system --gid 1001 appgroup \
 && adduser --system --uid 1001 --ingroup appgroup appuser \
 && chown -R appuser:appgroup /app

USER appuser
CMD ["python", "run_agent.py", "--mode", "unified"]

ENV PYTHONPATH=/app:/app/quantum_integration/quantum-limit-graph-v2.4.0/limit-agentbench





ENV KEEPALIVE_FOR_CONTAINER=1
