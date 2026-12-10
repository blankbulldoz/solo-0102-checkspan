FROM python:3.12-slim-bookworm
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY checkspan checkspan
COPY drill drill
COPY web web
COPY sql sql
RUN python -m compileall -q checkspan drill
CMD ["python", "-m", "checkspan.server"]
