# 🌍 GDELT Gerçek Zamanlı Küresel Olay İzleme ve Büyük Veri Analitik Platformu

![Python](https://img.shields.io/badge/Python-3.9%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark%203.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.x-005571?style=for-the-badge&logo=elasticsearch&logoColor=white)
![Kibana](https://img.shields.io/badge/Kibana-Dashboards-005571?style=for-the-badge&logo=kibana&logoColor=white)

**GDELT (Global Database of Events, Language, and Tone)** veri tabanından her 15 dakikada bir güncellenen küresel haber, diplomatik gelişme ve toplumsal olay verilerini gerçek zamanlı (streaming) olarak toplayan, işleyen, indeksleyen ve **5 farklı stratejik izleme modülü** üzerinden görselleştiren uçtan uca (end-to-end) bir Büyük Veri (Big Data) projesidir.

---

## 📋 İçindekiler

- [Projenin Amacı ve Kapsamı](#-projenin-amacı-ve-kapsamı)
- [Sistem Mimarisi](#-sistem-mimarisi)
- [Kullanılan Teknolojiler](#-kullanılan-teknolojiler)
- [Geliştirilen Analiz Modülleri (Dashboard'lar)](#-geliştirilen-analiz-modülleri-dashboardlar)
- [Veri Analizi ve Temel Bulgular](#-veri-analizi-ve-temel-bulgular)
- [Proje Dizin Yapısı](#-proje-dizin-yapısı)
- [Kurulum ve Çalıştırma Rehberi](#-kurulum-ve-çalıştırma-rehberi)
- [Kibana Yapılandırması](#-kibana-yapılandırması)
- [Elasticsearch İndeks Şemaları](#-elasticsearch-indeks-şemaları)
- [Sık Karşılaşılan Hatalar ve Çözümleri](#-sık-karşılaşılan-hatalar-ve-çözümleri)

---

## 🎯 Projenin Amacı ve Kapsamı

Küresel ölçekte her saniye üretilen binlerce haber, diplomatik hamle ve toplumsal hareketlilik verisini geleneksel veritabanlarıyla takip etmek ve analiz etmek imkânsızdır. Bu proje, statik raporların aksine canlı veri akışına dayalı, sürekli güncellenen bir **"Dijital İzleme ve Karar Destek Platformu"** sunar.

Uçtan uca veri boru hattı (pipeline) şu aşamalardan oluşur:

1. **Veri Toplama (Ingestion):** GDELT v2 sunucusunun her 15 dakikada bir yayınladığı sıkıştırılmış olay dosyaları (`Export CSV`) otomatik olarak algılanır ve diske yazılmadan bellek içinde (in-memory) açılır.
2. **Asenkron Mesajlaşma (Streaming):** Ham veri satırları veri kaybını önlemek amacıyla Apache Kafka üzerindeki `gdelt-test` topic'inde tamponlanır.
3. **Dağıtık İşleme ve ETL (Processing):** Apache Spark Structured Streaming ile mikro-batch'ler halinde okunan veriler ayrıştırılır; boş/hatalı kayıtlar temizlenir, `AvgTone` değerine göre duygu durumu (`Pozitif`, `Negatif`, `Notr`) sınıflandırılır ve veriler **Global** ile **Türkiye** akışlarına ayrılır.
4. **Depolama ve İndeksleme (Storage):** Temizlenen kayıtlar, coğrafi haritalama (`geo_point`) desteğiyle Elasticsearch üzerindeki `gdelt_global` ve `gdelt_turkey` indekslerine toplu (bulk) olarak yazılır.
5. **Görselleştirme (BI & Monitoring):** Elasticsearch verileri Kibana üzerinde 5 farklı stratejik izleme paneline dönüştürülür.

---

## 🏗️ Sistem Mimarisi

```text
┌─────────────────────┐      ┌──────────────────────┐      ┌──────────────────────────┐
│   GDELT Project v2  │      │   Python Producer    │      │      Apache Kafka        │
│ (15 dk'da bir ZIP)  │─────▶│ (gdelt_producer.py)  │─────▶│  Topic: gdelt-test       │
└─────────────────────┘      └──────────────────────┘      │  (+ Apache Zookeeper)    │
                                                           └────────────┬─────────────┘
                                                                        │
                                             ┌──────────────────────────┴──────────────────────────┐
                                             ▼                                                     ▼
                              ┌─────────────────────────────┐                       ┌─────────────────────────────┐
                              │   Spark Global Processor    │                       │   Spark Turkey Processor    │
                              │   (spark_pro_global.py)     │                       │    (spark_processor.py)     │
                              │  ETL + Sentiment + GeoPoint │                       │  Filter(TUR) + Sentiment    │
                              └──────────────┬──────────────┘                       └──────────────┬──────────────┘
                                             ▼                                                     ▼
                              ┌─────────────────────────────┐                       ┌─────────────────────────────┐
                              │  Elasticsearch Index:       │                       │  Elasticsearch Index:       │
                              │       gdelt_global          │                       │        gdelt_turkey         │
                              └──────────────┬──────────────┘                       └──────────────┬──────────────┘
                                             └──────────────────────────┬──────────────────────────┘
                                                                        ▼
                                                           ┌──────────────────────────┐
                                                           │          Kibana          │
                                                           │  5 Stratejik Dashboard   │
                                                           └──────────────────────────┘
```

### Veri Akışı ve İşleme Ekran Görüntüleri

| GDELT Veri Akışı (Kafka Producer) | GDELT Veri İşleme (Spark Structured Streaming) |
| :---: | :---: |
| ![GDELT Veri Akışı](assets/gdelt-data-flow.png) | ![GDELT Veri İşleme](assets/gdelt-spark-processing.png) |

---

## 🛠️ Kullanılan Teknolojiler

| Teknoloji | Katman | Proje İçindeki Rolü |
| :--- | :--- | :--- |
| **GDELT Project v2** | Veri Kaynağı | 100'den fazla dildeki dünya haberlerini CAMEO olay kodları, aktörler, coğrafi koordinatlar ve duygu tonuyla 15 dakikalık periyotlarda sağlar. |
| **Apache Zookeeper** | Koordinasyon | Kafka broker'larının yönetimi, küme sağlığı ve konfigürasyon senkronizasyonunu üstlenir. |
| **Apache Kafka** | Mesajlaşma / Streaming | Yüksek hacimli ham olay verilerini `gdelt-test` topic'inde tamponlayarak asenkron ve kayıpsız iletim sağlar. |
| **Apache Spark (PySpark)** | Dağıtık Veri İşleme | Structured Streaming ile mikro-batch ETL, şema ayrıştırma, veri temizleme ve duygu sınıflandırması gerçekleştirir. |
| **Elasticsearch** | NoSQL Arama & Analitik | İşlenmiş verileri hızlı sorgulama, agregasyon ve harita görselleştirmesi (`geo_point`) için indeksler. |
| **Kibana** | Görselleştirme (BI) | Canlı tablolar, sayaçlar, bar/halka grafikler ve coğrafi haritalarla karar destek panelleri sunar. |

---

## 📊 Geliştirilen Analiz Modülleri (Dashboard'lar)

### 1. MONITOR 1: GDELT Türkiye Monitörü (Ulusal İzleme Modülü)
Küresel veri havuzundan yalnızca Türkiye (`Actor1CountryCode: TUR`) ile ilişkili olayların filtrelenerek `gdelt_turkey` indeksine aktarıldığı ulusal istihbarat panelidir.

![GDELT Türkiye Ulusal İzleme Monitörü](assets/monitor1-turkey-overview.png)

Panel **4 temel bileşenden** oluşur:
- **Akan Haber Akışı ve Detay Tablosu (`Data Table`):** `SQLDate`, `Actor1Name`, `EventCode` (CAMEO) ve `Median of AvgTone` sütunlarıyla olay bazlı derinlemesine inceleme (*drill-down*) sağlar. Örneğin `ISTANBUL` kaynaklı bir haber `+4.627` (pozitif) tona sahipken, `TURKEY` etiketli başka bir olay `-3.298` (negatif) tonda gözlemlenebilir.
- **Toplam İşlenen Haber Sayısı (`Metric / Counter`):** Aktif zaman penceresindeki olay hacmini göstererek veri akış hızını (*velocity*) ve gündem yoğunluğunu ölçer.
- **En Çok Konuşulan Aktörler (`Horizontal Bar Chart`):** `Actor1Name` sıklığına göre öne çıkan aktörleri sıralar; `TURKEY` ve `TURKISH` etiketlerinin yanında `ISTANBUL` ve `SMYRNA` (İzmir) gibi şehir bazlı yerel hareketlilikleri de yakalar.
- **Haber Pozitifliği / Negatifliği (`Donut Chart`):** `AvgTone` değerine göre haberlerin duygu dağılımını gösterir (örnek pencerede `%51.02 Negatif`, `%48.98 Pozitif`).

| Akan Haber Akışı Tablosu | Toplam Haber Sayısı Sayacı |
| :---: | :---: |
| ![Akan Haber Akışı](assets/monitor1-table.png) | ![Toplam Haber Sayacı](assets/monitor1-counter.png) |

| En Çok Konuşulan Aktörler | Haber Duygu Dağılımı (Sentiment) |
| :---: | :---: |
| ![En Çok Konuşulan Aktörler](assets/monitor1-actors.png) | ![Sentiment Dağılımı](assets/monitor1-sentiment.png) |

---

### 2. MONITOR 2: Küresel Güçler (Global Powers)
`ActionGeo_CountryCode` alanına göre ülkeleri olay hacmine göre sıralar. ABD (`USA`), Çin (`CHN`) ve Rusya (`RUS`) gibi küresel aktörlerin dünya gündemindeki ağırlığını ve veri akışındaki payını ortaya koyar.

![Küresel Güçler Bar Grafiği](assets/monitor2-global-powers.png)

---

### 3. MONITOR 3: Savaş ve Protesto (Conflict & War — Erken Uyarı Sistemi)
Barışçıl ve diplomatik haberleri filtreleyerek yalnızca toplumsal hareketlilik ve çatışma verilerini izole eder:
- **Protesto ve Gösteriler (`EventCode: 14*`):** Halk ayaklanmaları, yürüyüşler ve mitinglerin yoğunlaştığı ülkeleri tespit eder.
- **Savaş ve Şiddet (`EventCode: 19*` ve `20*`):** Askeri güç kullanımı ve konvansiyonel olmayan şiddet olaylarını izleyerek bölgesel riskler için erken uyarı sunar.

| En Çok Protesto Olan Ülkeler (`EventCode: 14*`) | En Çok Çatışma/Savaş Olan Ülkeler (`EventCode: 19*, 20*`) |
| :---: | :---: |
| ![Protesto Analizi](assets/monitor3-protests.png) | ![Savaş ve Şiddet Analizi](assets/monitor3-war.png) |

---

### 4. MONITOR 4: Küresel Mutluluk / Duygu Analizi (Global Sentiment)
Olayların yalnızca sayısını değil, niteliğini de ölçer. `AvgTone` sütununun ortalaması alınarak kriz bölgelerinin (negatif skorlar) istikrarlı bölgelerle (pozitif skorlar) karşılaştırılmasını sağlar.

![Dünya Mutluluk Endeksi Bar Grafiği](assets/monitor4-global-sentiment.png)

---

### 5. MONITOR 5: Global Map (Coğrafi İstihbarat)
`ActionGeo_Lat` ve `ActionGeo_Long` koordinatlarının `geo_point` formatında harita üzerine işlenmesidir. Olay noktaları ve bölgeler `AvgTone` değerine göre dinamik renk ölçeğiyle kodlanır.

| Kıtalar Karşılaştırması Dünya Haritası | Ülkeler Karşılaştırması Dünya Haritası |
| :---: | :---: |
| ![Kıtalar Haritası](assets/monitor5-map-continents.png) | ![Ülkeler Haritası](assets/monitor5-map-countries.png) |

![Mutluluk Endeksi Karşılaştırma Ölçeği](assets/monitor5-map-legend.png)

---

## 🔍 Veri Analizi ve Temel Bulgular

- **Hacim vs. İçerik (Tone) Dengesi:** Olay hacmi en yüksek ülkelerin (örn. ABD) `AvgTone` skorlarının sürekli dalgalandığı; çok konuşulmanın her zaman pozitif gündem anlamına gelmediği gözlemlenmiştir.
- **Veri Temizliğinin Önemi:** Ham GDELT verisinde bulunan boş (`empty`/`null`) aktör kayıtları, `NaN` koordinat değerleri ve hatalı ülke kodları Spark ile Kibana katmanlarında filtrelenerek veri kalitesi güvence altına alınmıştır.
- **Coğrafi Kümelenme:** Diplomatik iş birliği (`EventCode: 01-05`) olayları sayıca yüksek olsa da çatışma (`EventCode: 19-20`) olaylarının Orta Doğu ve Doğu Avrupa gibi bölgelerde kümelendiği harita modülüyle tespit edilmiştir.

---

## 📁 Proje Dizin Yapısı

```text
gdelt-realtime-monitoring/
├── assets/                          # Mimari ve Kibana dashboard ekran görüntüleri
│   ├── gdelt-data-flow.png
│   ├── gdelt-spark-processing.png
│   ├── monitor1-turkey-overview.png
│   ├── monitor1-table.png
│   ├── monitor1-counter.png
│   ├── monitor1-actors.png
│   ├── monitor1-sentiment.png
│   ├── monitor2-global-powers.png
│   ├── monitor3-protests.png
│   ├── monitor3-war.png
│   ├── monitor4-global-sentiment.png
│   ├── monitor5-map-continents.png
│   ├── monitor5-map-countries.png
│   └── monitor5-map-legend.png
├── src/
│   ├── gdelt_producer.py            # GDELT v2 -> Apache Kafka veri üreticisi
│   ├── spark_pro_global.py          # Kafka -> Spark -> Elasticsearch (gdelt_global)
│   └── spark_processor.py           # Kafka -> Spark -> Elasticsearch (gdelt_turkey)
├── .env.example                     # Ortam değişkenleri şablonu
├── .gitignore
├── requirements.txt
└── README.md
```

---

## ⚙️ Kurulum ve Çalıştırma Rehberi

### 1. Ön Gereksinimler

Projeyi yerel makinenizde çalıştırmadan önce aşağıdaki bileşenlerin kurulu olması gerekir:

- **Python:** 3.9 veya üzeri
- **Java (JDK):** 11 veya 17 *(Apache Spark için zorunludur, `JAVA_HOME` tanımlı olmalıdır)*
- **Apache Kafka & Zookeeper:** 3.x *(Varsayılan portlar: Zookeeper `2181`, Kafka `9092`)*
- **Elasticsearch:** 8.x *(Varsayılan adres: `http://localhost:9200`)*
- **Kibana:** 8.x *(Varsayılan adres: `http://localhost:5601`)*

---

### 2. Projeyi Klonlayın ve Python Ortamını Hazırlayın

```bash
git clone [https://github.com/](https://github.com/)<elifgunaydin>/gdelt-realtime-monitoring.git
cd gdelt-realtime-monitoring

# Sanal ortam (Virtual Environment) oluşturma
python -m venv .venv

# Sanal ortamı aktifleştirme (Windows PowerShell / CMD)
.venv\Scripts\activate

# Sanal ortamı aktifleştirme (macOS / Linux)
source .venv/bin/activate

# Gerekli Python kütüphanelerini kurma
pip install -r requirements.txt
```

---

### 3. Altyapı Servislerini Başlatın

Her servisi kendi terminal penceresinde (veya arka plan servisi olarak) sırasıyla başlatın:

#### Adım 3.1: Zookeeper ve Kafka'yı Başlatın
Kafka kurulum dizininize giderek:

```bash
# 1. Zookeeper'ı başlatın (Linux/macOS)
bin/zookeeper-server-start.sh config/zookeeper.properties
# Windows için:
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties

# 2. Yeni bir terminalde Kafka Broker'ı başlatın (Linux/macOS)
bin/kafka-server-start.sh config/server.properties
# Windows için:
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

#### Adım 3.2: Kafka Topic'ini Oluşturun
```bash
# Linux/macOS
bin/kafka-topics.sh --create --topic gdelt-test --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Windows
.\bin\windows\kafka-topics.bat --create --topic gdelt-test --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

#### Adım 3.3: Elasticsearch ve Kibana'yı Başlatın
- Elasticsearch'ü başlatın ve tarayıcıdan `http://localhost:9200` adresinin JSON yanıt döndürdüğünü doğrulayın.
- *(Not: Yerel geliştirme ortamında HTTP erişimi için `elasticsearch.yml` içinde `xpack.security.enabled: false` ayarı kullanılabilir.)*
- Kibana'yı başlatın ve `http://localhost:5601` adresinin açıldığını doğrulayın.

---

### 4. Ortam Değişkenlerini Ayarlayın (Opsiyonel)

Kodlar varsayılan olarak yerel adreslerle (`localhost:9092`, `http://localhost:9200`) doğrudan çalışır. Farklı port veya sunucu kullanacaksanız `.env.example` dosyasını referans alarak ortam değişkenlerini tanımlayabilirsiniz:

```env
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=gdelt-test
ELASTICSEARCH_HOST=http://localhost:9200
ES_GLOBAL_INDEX=gdelt_global
ES_TURKEY_INDEX=gdelt_turkey
```

---

### 5. Veri Boru Hattını (Pipeline) Çalıştırın

Tüm altyapı servisleri ayakta olduktan sonra proje ana dizininde **3 ayrı terminal** açın (her birinde `.venv` aktif olacak şekilde) ve aşağıdaki sırayla çalıştırın:

**Terminal 1 — GDELT Veri Üreticisi (Producer):**
```bash
python src/gdelt_producer.py
```
> GDELT sunucusundan en güncel 15 dakikalık ZIP paketini indirir, bellek içinde açar ve tüm satırları `gdelt-test` Kafka topic'ine gönderir. Ardından her 60 saniyede bir yeni güncelleme olup olmadığını kontrol eder.

**Terminal 2 — Global Veri İşleyici (Spark Structured Streaming):**
```bash
python src/spark_pro_global.py
```
> İlk çalıştırmada Spark'ın Kafka bağlayıcı paketini (`spark-sql-kafka-0-10_2.12:3.5.0`) otomatik indirir, `gdelt_global` indeksini `geo_point` şemasıyla oluşturur ve gelen verileri mikro-batch olarak işler.

**Terminal 3 — Türkiye Veri İşleyici (Spark Structured Streaming):**
```bash
python src/spark_processor.py
```
> `Actor1CountryCode == "TUR"` filtresiyle Türkiye'ye ait olayları ayrıştırır ve `gdelt_turkey` indeksine yazar.

---

## 📈 Kibana Yapılandırması

Veriler Elasticsearch'e akmaya başladıktan sonra `http://localhost:5601` arayüzünde şu adımları izleyin:

1. Sol menüden **Stack Management → Data Views → Create data view** yolunu izleyin.
2. **Global veriler için:**
   - **Name:** `GDELT Global`
   - **Index pattern:** `gdelt_global`
   - **Timestamp field:** `IslemZamani`
3. **Türkiye verileri için:**
   - **Name:** `GDELT Turkey`
   - **Index pattern:** `gdelt_turkey`
   - **Timestamp field:** `IslemZamani`
4. **Analytics → Discover** sekmesinden canlı akan verileri doğrulayıp **Dashboard** bölümünden grafik ve haritaları (Maps → `location` alanı) oluşturun.

---

## 🗄️ Elasticsearch İndeks Şemaları

<details>
<summary><strong>gdelt_global Mapping Yapısı</strong></summary>

```json
{
  "properties": {
    "IslemZamani": { "type": "date" },
    "SQLDate": { "type": "keyword" },
    "Actor1Name": { "type": "keyword" },
    "Actor1CountryCode": { "type": "keyword" },
    "ActionGeo_CountryCode": { "type": "keyword" },
    "EventCode": { "type": "keyword" },
    "AvgTone": { "type": "float" },
    "SentimentType": { "type": "keyword" },
    "location": { "type": "geo_point" }
  }
}
```
</details>

<details>
<summary><strong>gdelt_turkey Mapping Yapısı</strong></summary>

```json
{
  "properties": {
    "IslemZamani": { "type": "date" },
    "SQLDate": { "type": "keyword" },
    "Actor1Name": { "type": "keyword" },
    "EventCode": { "type": "keyword" },
    "AvgTone": { "type": "float" },
    "SentimentType": { "type": "keyword" }
  }
}
```
</details>

---

## 🧯 Sık Karşılaşılan Hatalar ve Çözümleri

- **`NoBrokersAvailable` (Kafka Bağlantı Hatası):** Zookeeper ve Kafka broker'ın ayakta olduğundan ve `localhost:9092` portunda dinlediğinden emin olun.
- **Elasticsearch `ConnectionError` veya SSL Hatası:** Elasticsearch 8.x varsayılan olarak HTTPS ve şifreli kimlik doğrulama ile başlar. Yerel testlerde `elasticsearch.yml` içinde `xpack.security.enabled: false` yapın veya `ELASTICSEARCH_HOST` adresini HTTPS + kimlik bilgileriyle güncelleyin.
- **Spark `JAVA_HOME is not set` Hatası:** Sisteminizde JDK 11 veya 17 kurulu olduğundan ve `JAVA_HOME` ortam değişkeninin doğru tanımlandığından emin olun.
- **Windows `winutils.exe` / `HADOOP_HOME` Uyarısı:** Windows'ta PySpark checkpoint yazarken hata alırsanız, uyumlu bir `winutils.exe` dosyasını `C:\hadoop\bin` dizinine koyup `HADOOP_HOME=C:\hadoop` ortam değişkenini tanımlayın.
- **Spark Yeniden Başlatıldığında Veri Tekrarı:** Kodlar `./checkpoints/` klasörünü kullanır. Sıfırdan temiz bir veri akışı başlatmak isterseniz bu klasörü silip yeniden çalıştırabilirsiniz.