FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    MALL_AB_HOST=0.0.0.0 \
    MALL_AB_PORT=8000 \
    MALL_AB_DB_PATH=/app/data/mall_ab_governor.db \
    MALL_AB_CONFIG_PATH=/app/configs/mall_ab_layers.json

WORKDIR /app

COPY configs ./configs
COPY src ./src
COPY tests ./tests
COPY sample_data ./sample_data

RUN mkdir -p /app/data

EXPOSE 8000

CMD ["python3", "-m", "mall_ab_governor.server", "--host", "0.0.0.0", "--port", "8000"]
