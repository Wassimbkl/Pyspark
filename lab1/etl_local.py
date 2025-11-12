# lab1/etl_local.py

from common.spark_utils import build_spark
from pyspark.sql.functions import col, avg, count, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pathlib import Path

# ✅ Initialisation Spark
spark = build_spark("PF-Lab1-ETL")

# ✅ Schéma adapté à ton dataset Kaggle
schema = StructType([
    StructField("temperature", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("vibration", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("equipment", StringType()),
    StructField("location", StringType()),
    StructField("faulty", DoubleType())
])

# ✅ Lecture du dataset
df = spark.read.csv("data/equipment_anomaly_data.csv", header=True, schema=schema)

# ✅ Définition de la catégorie de santé
df = df.withColumn(
    "health_category",
    when((col("faulty") == 1.0), "critical")
    .when((col("vibration") >= 2.0) | (col("temperature") >= 80), "warning")
    .otherwise("normal")
)

# ✅ Agrégation par équipement + catégorie + localisation
agg = df.groupBy("equipment", "location", "health_category").agg(
    avg("vibration").alias("avg_vibration"),
    avg("temperature").alias("avg_temperature"),
    avg("pressure").alias("avg_pressure"),
    count("*").alias("event_count")
).orderBy("equipment", "location", "health_category")

# ✅ Affichage des 20 premières lignes
agg.show(20, truncate=False)

# ✅ Sauvegarde en CSV au lieu de Parquet (pour éviter le bug Hadoop sur Windows)
out_dir = Path("output/etl_csv")
agg.write.mode("overwrite").option("header", True).csv(str(out_dir))

print(f"✅ Fichier CSV généré dans : {out_dir.resolve()}")

# ✅ Stop Spark
spark.stop()
