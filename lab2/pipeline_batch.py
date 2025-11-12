# lab2/pipeline_batch.py
from common.spark_utils import build_spark
from pyspark.sql.functions import col, when, avg, count, lit, to_timestamp, expr, floor
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = build_spark("PF-Lab2-Batch")

# 1) Lire le dataset Kaggle (identique Lab1)
schema = StructType([
    StructField("temperature", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("vibration", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("equipment", StringType()),
    StructField("location", StringType()),
    StructField("faulty", DoubleType())
])

df = spark.read.csv("data/equipment_anomaly_data.csv", header=True, schema=schema)

# 2) Simuler un timestamp (pour jouer le rôle de logs horaires)
#    -> on fabrique un "event_time" à partir d’un index de ligne modulo 24
df_idx = df.withColumn("_row_id", expr("monotonically_increasing_id()"))
df_ts = (
    df_idx.withColumn("hour", (col("_row_id") % 24).cast("int"))
          .withColumn("event_time", to_timestamp(expr("make_timestamp(2025,10,11, hour, 0, 0)")))
          .drop("_row_id")
)

# 3) Catégorie santé (comme Lab1)
df_h = df_ts.withColumn(
    "health_category",
    when(col("faulty") == 1.0, "critical")
    .when((col("vibration") >= 2.0) | (col("temperature") >= 80), "warning")
    .otherwise("normal")
)

# 4) Lire la métadata et faire une join
meta = spark.read.csv("data/equipment_metadata.csv", header=True, inferSchema=True)
df_join = df_h.join(meta, on=["equipment", "location"], how="left")

# 5) Métriques par heure & équipement (exemple)
agg_hour = (
    df_join.groupBy("equipment", "location", expr("hour(event_time)").alias("hour"), "health_category")
    .agg(
        avg("temperature").alias("avg_temp"),
        avg("vibration").alias("avg_vib"),
        avg("pressure").alias("avg_press"),
        count("*").alias("events")
    )
    .orderBy("equipment", "location", "hour", "health_category")
)

agg_hour.show(20, truncate=False)

# 6) Ecriture CSV partitionnée (par equipment / location / hour)
(
    agg_hour
    .repartition(1)  # pour obtenir peu de fichiers (simple pour corriger)
    .write
    .mode("overwrite")
    .option("header", True)
    .partitionBy("equipment", "location", "hour")
    .csv("output/lab2/agg_hour_csv")
)

print("✅ Lab2 OK : output/lab2/agg_hour_csv")
spark.stop()
