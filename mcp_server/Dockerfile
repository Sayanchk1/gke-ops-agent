FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY gke_ops_mcp ./gke_ops_mcp
RUN python -m compileall -q gke_ops_mcp && useradd -u 10001 -M app
USER 10001
EXPOSE 8080
CMD ["python", "-m", "gke_ops_mcp.server"]
