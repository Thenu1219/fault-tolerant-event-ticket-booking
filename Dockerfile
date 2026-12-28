FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Keep dependency installation cacheable separately from application code.
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/

# Docker initializes a new named volume from this writable directory.
# Use an unprivileged numeric identity; existing volumes are never chowned.
RUN mkdir -p /data && chown 10001:10001 /data
USER 10001:10001

EXPOSE 8000

CMD ["python", "-m", "uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
