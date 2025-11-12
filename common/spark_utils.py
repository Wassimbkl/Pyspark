import os
from pyspark.sql import SparkSession

def build_spark(app_name: str):
    # 🔧 Forcer le JAVA_HOME et HADOOP_HOME au bon format
    os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot"
    os.environ["HADOOP_HOME"] = r"C:\\hadoop"  # 👈 Double antislash ici obligatoire
    os.environ["PATH"] = (
        os.environ["JAVA_HOME"] + r"\bin;"
        + os.environ["HADOOP_HOME"] + r"\bin;"
        + os.environ["PATH"]
    )

    print(f"JAVA_HOME = {os.environ['JAVA_HOME']}")
    print(f"HADOOP_HOME = {os.environ['HADOOP_HOME']}")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        # Ajout explicite côté Spark JVM
        .config("spark.driver.extraJavaOptions", "-Dhadoop.home.dir=C:\\\\hadoop")
        .config("spark.executor.extraJavaOptions", "-Dhadoop.home.dir=C:\\\\hadoop")
        .config("spark.hadoop.home.dir", "C:\\\\hadoop")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .getOrCreate()
    )

    print(f"✅ SparkSession initialisée : {app_name}")
    return spark
