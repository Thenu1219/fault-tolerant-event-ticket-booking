FROM python:3.12-slim@sha256:c0f2c86bffc717a7b42cb53ff6022ff5f51f25f355ef496fca4b06b316e78fcd

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Keep dependency installation cacheable separately from application code.
COPY requirements.txt constraints-linux.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt -c constraints-linux.txt

COPY src/ ./src/

# Docker initializes a new named volume from this writable directory.
# Use an unprivileged numeric identity; existing volumes are never chowned.
RUN mkdir -p /data && chown 10001:10001 /data
USER 10001:10001

EXPOSE 8000

CMD ["python", "-m", "uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
