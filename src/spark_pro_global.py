import math
import os

from elasticsearch import Elasticsearch, helpers
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, split, when
from pyspark.sql.types import FloatType

# --- AYARLAR ---
KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "gdelt-test")
ES_HOST = os.getenv("ELASTICSEARCH_HOST", "http://localhost:9200")
ES_INDEX = os.getenv("ES_GLOBAL_INDEX", "gdelt_global")
CHECKPOINT_DIR = os.getenv("SPARK_GLOBAL_CHECKPOINT", "./checkpoints/gdelt_global")

spark = (
    SparkSession.builder.appName("GDELT_Global_Intelligence")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def get_es_client():
    return Elasticsearch(ES_HOST)


def setup_elasticsearch_index():
    es = get_es_client()
    if es.indices.exists(index=ES_INDEX):
        print(f"'{ES_INDEX}' indeksi zaten mevcut, mevcut veriler korunuyor.")
        return

    mappings = {
        "properties": {
            "IslemZamani": {"type": "date"},
            "SQLDate": {"type": "keyword"},
            "Actor1Name": {"type": "keyword"},
            "Actor1CountryCode": {"type": "keyword"},
            "ActionGeo_CountryCode": {"type": "keyword"},
            "EventCode": {"type": "keyword"},
            "AvgTone": {"type": "float"},
            "SentimentType": {"type": "keyword"},
            "location": {"type": "geo_point"},
        }
    }
    es.indices.create(index=ES_INDEX, mappings=mappings)
    print(f"'{ES_INDEX}' global indeksi harita ayarlariyla olusturuldu.")


def write_to_elasticsearch(df, epoch_id):
    if df.isEmpty():
        print(f"Batch {epoch_id}: Veri bekleniyor...")
        return

    pdf = df.toPandas()
    es = get_es_client()
    actions = []

    for _, row in pdf.iterrows():
        doc = row.to_dict()

        if "IslemZamani" in doc and doc["IslemZamani"] is not None:
            doc["IslemZamani"] = row["IslemZamani"].isoformat()

        # AvgTone NaN kontrolu
        avg_tone = doc.get("AvgTone")
        if avg_tone is not None and isinstance(avg_tone, float) and math.isnan(avg_tone):
            doc["AvgTone"] = None

        # Koordinat kontrolu
        lat = row["ActionGeo_Lat"]
        lon = row["ActionGeo_Long"]
        if (
            lat is not None
            and lon is not None
            and not math.isnan(lat)
            and not math.isnan(lon)
        ):
            doc["location"] = f"{lat},{lon}"

        doc.pop("ActionGeo_Lat", None)
        doc.pop("ActionGeo_Long", None)

        actions.append({"_index": ES_INDEX, "_source": doc})

    if actions:
        success, errors = helpers.bulk(es, actions, raise_on_error=False)
        print(f"Batch {epoch_id}: {success} GLOBAL kayit islendi (Hata: {len(errors)}).")


setup_elasticsearch_index()

df_raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

lines = df_raw.selectExpr("CAST(value AS STRING)")
split_col = split(lines.value, "\t")

df_parsed = (
    lines.withColumn("SQLDate", split_col.getItem(1))
    .withColumn("Actor1Name", split_col.getItem(6))
    .withColumn("Actor1CountryCode", split_col.getItem(7))
    .withColumn("EventCode", split_col.getItem(26))
    .withColumn("AvgTone", split_col.getItem(34).cast(FloatType()))
    .withColumn("ActionGeo_CountryCode", split_col.getItem(51))
    .withColumn("ActionGeo_Lat", split_col.getItem(56).cast(FloatType()))
    .withColumn("ActionGeo_Long", split_col.getItem(57).cast(FloatType()))
    .withColumn("IslemZamani", current_timestamp())
)

df_clean = df_parsed.filter((col("Actor1Name").isNotNull()) & (col("Actor1Name") != ""))

df_final = df_clean.withColumn(
    "SentimentType",
    when(col("AvgTone") > 0, "Pozitif")
    .when(col("AvgTone") < 0, "Negatif")
    .otherwise("Notr"),
).select(
    "SQLDate",
    "Actor1Name",
    "Actor1CountryCode",
    "ActionGeo_CountryCode",
    "EventCode",
    "AvgTone",
    "SentimentType",
    "ActionGeo_Lat",
    "ActionGeo_Long",
    "IslemZamani",
)

query = (
    df_final.writeStream.outputMode("append")
    .option("checkpointLocation", CHECKPOINT_DIR)
    .foreachBatch(write_to_elasticsearch)
    .start()
)

print("GLOBAL IZLEME SISTEMI BASLADI...")
query.awaitTermination()