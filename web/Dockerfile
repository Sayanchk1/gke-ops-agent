FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY app ./app
RUN python -m compileall -q app && useradd -u 10001 -M app
USER 10001
EXPOSE 8000
CMD ["python", "-m", "app.main"]
