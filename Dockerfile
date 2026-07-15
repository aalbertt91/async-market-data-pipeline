# Performans ve hafiflik açısından finans projelerinde Alpine veya Slim tercih edilir.
FROM python:3.11-slim

# Python'ın terminale logları anlık basması (buffer etmemesi) için
ENV PYTHONUNBUFFERED=1

# Container içinde çalışma dizini oluşturuyoruz
WORKDIR /app

# Sistem bağımlılıklarını ve gcc gibi derleyicileri yüklüyoruz (asyncpg derleme için isteyebilir)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Önce requirements.txt'yi kopyalayıp cache mekanizmasından yararlanıyoruz
COPY requirements.txt .

# Bağımlılıkları yüklüyoruz
RUN pip install --no-cache-dir -r requirements.txt

# Projedeki tüm kodları container içine kopyalıyoruz
COPY . .

# Uygulamayı başlatacak ana komut (Aşama 3'te içini dolduracağımız dosya)
CMD ["python", "src/ingestion_engine.py"]