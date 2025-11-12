# lab4/streaming_iot.py
from common.spark_utils import build_spark
from pyspark.sql.functions import from_json, col, avg, window, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
import time

# ---------------------------------------------------------
# 1) Initialisation de Spark
# ---------------------------------------------------------
spark = build_spark("PF-Lab4-Streaming")

# ---------------------------------------------------------
# 2) Lecture du flux (socket depuis le producteur Python)
# ---------------------------------------------------------
df_raw = (
    spark.readStream
         .format("socket")
         .option("host", "localhost")
         .option("port", 9999)
         .load()
)

# ---------------------------------------------------------
# 3) Schéma JSON
# ---------------------------------------------------------
schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("equipment", StringType()),
    StructField("location", StringType()),
    StructField("temp", DoubleType()),
    StructField("vibration", DoubleType()),
    StructField("timestamp", StringType()),
])

df = (
    df_raw.select(from_json(col("value"), schema).alias("data"))
          .select("data.*")
          .withColumn("event_time", to_timestamp(col("timestamp")))
          .dropna(subset=["event_time", "equipment", "location"])
)

# ---------------------------------------------------------
# 4) Fenêtre de 5 minutes glissante chaque 1 minute
# ---------------------------------------------------------
df_agg = (
    df.withWatermark("event_time", "5 minutes")   # ← 🟢 ajout ici
      .groupBy(
          window(col("event_time"), "5 minutes", "1 minute"),
          col("equipment"),
          col("location")
      )
      .agg(
          avg("temp").alias("avg_temp"),
          avg("vibration").alias("avg_vibration")
      )
)
from pyspark.sql.functions import col

df_agg_flat = df_agg.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("equipment"),
    col("location"),
    col("avg_temp"),
    col("avg_vibration")
)

# ---------------------------------------------------------
# 5) Sorties streaming
#    - console : pour le debug
#    - csv : pour sauvegarder les résultats
# ---------------------------------------------------------
q_console = (
    df_agg_flat.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", "false")
         .start()
)

q_files = (
    df_agg_flat.writeStream
         .outputMode("append")
         .format("csv")
         .option("path", "output/lab4/stream_csv")
         .option("checkpointLocation", "output/lab4/checkpoints")
         .option("header", "true")
         .start()
)


# ---------------------------------------------------------
# 6) Attente et arrêt propre
# ---------------------------------------------------------
print("\n✅ Streaming démarré.")
print("👉 Ouvre un autre terminal et lance : python -m lab4.send_iot\n")
print("🛑 Appuie sur Ctrl + C pour arrêter proprement.\n")

try:
    while True:
        time.sleep(2)
except KeyboardInterrupt:
    print("\n🛑 Arrêt du streaming...")
    q_console.stop()
    q_files.stop()
    spark.stop()
    print("✅ Spark arrêté proprement.")
