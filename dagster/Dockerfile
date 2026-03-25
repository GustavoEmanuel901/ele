FROM python:3.10-slim

# Install dagster and dependencies
RUN pip install dagster dagster-webserver

WORKDIR /opt/dagster/app

# Copy requirements first
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy configuration files (if they exist)
COPY workspace.yaml* ./
COPY dagster.yaml* ./

# Create necessary directories
RUN mkdir -p /opt/dagster/storage/logs

EXPOSE 3000

# Default command
CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000"]