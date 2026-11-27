FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=UTC
RUN useradd -u 10001 -m aurena && mkdir -p /data && chown aurena /data
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY aurena_config.py aurena_http.py aurena_scraper.py head.py scheduler.py healthcheck.py certcheck.py ./
USER 10001
VOLUME /data
CMD ["python", "scheduler.py"]
