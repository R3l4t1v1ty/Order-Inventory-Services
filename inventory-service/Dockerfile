# Build context is the repository root (see docker-compose.yml) so we can
# copy the shared event contract into the image.
FROM python:3.13-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY inventory-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY shared ./shared
COPY inventory-service/app ./app

CMD ["python", "-u", "-m", "app.main"]
