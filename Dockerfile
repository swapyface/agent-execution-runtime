FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && \
    groupadd --gid 10001 runtime && useradd --uid 10001 --gid 10001 --no-create-home runtime && \
    mkdir /data && chown 10001:10001 /data
USER 10001:10001
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/readyz',timeout=2).close()"
ENTRYPOINT ["agent-runtime-serve", "--host", "0.0.0.0", "--database", "/data/runtime.sqlite"]
