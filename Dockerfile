FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --uid 10001 --create-home market && mkdir /data && chown market:market /data
COPY common/ common/
ARG SERVICE
COPY ${SERVICE}/ ${SERVICE}/
USER market
ENV DATA_DIR=/data
EXPOSE 8000

