FROM python:3.11-slim

# SUMO ikili dosyalarının (pip wheel) ihtiyaç duyduğu sistem kütüphaneleri
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 libx11-6 libxext6 libxrender1 libgl1 libglu1-mesa \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# eclipse-sumo paketi SUMO'yu site-packages/sumo altına kurar
ENV SUMO_HOME=/usr/local/lib/python3.11/site-packages/sumo \
    PYTHONUNBUFFERED=1

COPY app/ /app/

ENTRYPOINT ["python", "/app/bridge.py"]
