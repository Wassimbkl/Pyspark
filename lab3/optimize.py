# lab3/optimize.py
from common.spark_utils import build_spark
from pyspark.sql.functions import broadcast
import time

spark = build_spark("PF-Lab3-Optimize")

# 1) Lire la sortie Lab2
df = spark.read.option("header", True).csv("output/lab2/agg_hour_csv")

print("=== EXPLAIN ===")
df.explain(True)

# 2) Tests de partitionnement
for p in [2, 4, 8]:
    df_opt = df.repartition(p).cache()
    t0 = time.time()
    _ = df_opt.count()
    dt = time.time() - t0
    print(f"Partitions={p} -> count en {dt:.2f}s")

# 3) Broadcast join : rejoin avec la métadata (petite table)
meta = spark.read.option("header", True).csv("data/equipment_metadata.csv")
df_bj = df.join(broadcast(meta), on=["equipment", "location"], how="left")
print(f"df_bj = {df_bj.count()} lignes")

# 4) Checkpoint (tolérance aux pannes)
spark.sparkContext.setCheckpointDir("output/checkpoints/lab3")
df_ck = df_bj.checkpoint()
print(f"Checkpoint OK -> {df_ck.count()} lignes")

# 5) Écrire un CSV final optimisé
(
    df_ck.repartition(1)
    .write.mode("overwrite")
    .option("header", True)
    .csv("output/lab3/optimized_csv")
)

print("✅ Lab3 OK : output/lab3/optimized_csv (et checkpoints)")
spark.stop()
