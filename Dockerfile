# PySpark ETL Pipeline
# Multi-stage build for optimized image size

FROM apache/spark-py:v3.4.0 AS base

# Switch to root for package installation
USER root

# Set working directory
WORKDIR /app

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY dependencies/ ./dependencies/
COPY jobs/ ./jobs/
COPY configs/ ./configs/

# Create data directories
RUN mkdir -p /app/data/raw /app/data/processed

# Create non-root user for security
RUN useradd -m -u 1000 sparkuser && \
    chown -R sparkuser:sparkuser /app

USER sparkuser

# Set Python path for module imports
ENV PYTHONPATH=/app:$PYTHONPATH

# Health check - verify Spark is accessible
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "from pyspark.sql import SparkSession; print('OK')" || exit 1

# Default command runs the ETL job
CMD ["spark-submit", "--master", "local[*]", "/app/jobs/retail_etl.py"]
