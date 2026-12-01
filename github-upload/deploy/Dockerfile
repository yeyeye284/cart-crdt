FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY src ./src
COPY web ./web

EXPOSE 7000
HEALTHCHECK --interval=5s --timeout=3s --retries=10 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:7000/health', timeout=2)"

# 具体副本参数由 docker-compose 的 command 覆盖
CMD ["python", "-m", "src.server", "--replica", "A", "--host", "0.0.0.0", "--port", "7000"]
