FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STREAMFORGE_DATA_DIR=/app/data

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY streamforge ./streamforge
COPY examples ./examples

RUN useradd --create-home appuser && mkdir -p /app/data && chown -R appuser /app
USER appuser

EXPOSE 8000
# One worker on purpose: the broker keeps partition locks and group state in
# memory, so all requests must reach the same process.
CMD ["sh", "-c", "uvicorn streamforge.main:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1"]
