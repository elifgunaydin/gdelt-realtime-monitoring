import io
import os
import time
import zipfile
from datetime import datetime

import requests
from kafka import KafkaProducer

# --- AYARLAR (Ortam degiskenlerinden okunur, yoksa varsayilan kullanilir) ---
KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "gdelt-test")
GDELT_LAST_UPDATE_URL = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"
REQUEST_TIMEOUT = 30
POLL_INTERVAL_SECONDS = 60


def create_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVER,
            value_serializer=lambda v: v.encode("utf-8"),
        )
        print(f"Kafka Producer baglantisi basarili: {KAFKA_SERVER}")
        return producer
    except Exception as e:
        print(f"Kafka baglanti hatasi: {e}")
        return None


def get_latest_url():
    """GDELT sunucusundan en son Export CSV dosyasinin linkini alir."""
    try:
        response = requests.get(GDELT_LAST_UPDATE_URL, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        first_line = response.text.strip().splitlines()[0]
        parts = first_line.split(" ")
        if len(parts) >= 3:
            return parts[2]
        print("Beklenmeyen lastupdate.txt formati.")
        return None
    except Exception as e:
        print(f"URL alma hatasi: {e}")
        return None


def download_and_send(producer, url):
    print(f"Indiriliyor: {url}")
    try:
        response = requests.get(url, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()

        with zipfile.ZipFile(io.BytesIO(response.content)) as z:
            csv_filename = z.namelist()[0]
            print(f"Zip acildi, islenen dosya: {csv_filename}")

            count = 0
            with z.open(csv_filename) as f:
                for line in f:
                    decoded_line = line.decode("utf-8", errors="ignore").strip()
                    if decoded_line:
                        producer.send(TOPIC_NAME, decoded_line)
                        count += 1
                        if count % 1000 == 0:
                            print(f"{count} satir gonderildi...", end="\r")
                            time.sleep(0.05)

        producer.flush()
        print(f"\nTamamlandi! Toplam {count} satir Kafka'ya gonderildi.")
        return True
    except Exception as e:
        print(f"Isleme hatasi: {e}")
        return False


if __name__ == "__main__":
    producer = create_producer()
    last_processed_url = ""

    if producer:
        print("GDELT Canli Veri Akisi Baslatiliyor...")
        print("------------------------------------------")

        try:
            while True:
                current_url = get_latest_url()

                if current_url and current_url != last_processed_url:
                    print(f"\nYeni veri paketi bulundu! ({datetime.now().strftime('%H:%M:%S')})")
                    if download_and_send(producer, current_url):
                        last_processed_url = current_url
                        print("Bir sonraki guncelleme icin bekleniyor (yaklasik 15 dk)...")
                else:
                    print(".", end="", flush=True)

                time.sleep(POLL_INTERVAL_SECONDS)
        except KeyboardInterrupt:
            print("\nProducer kullanici tarafindan durduruldu.")
        finally:
            producer.close()