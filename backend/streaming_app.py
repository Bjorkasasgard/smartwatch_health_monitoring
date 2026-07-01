import os
import sys

os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
os.environ["PYSPARK_PYTHON"] = "python3"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python3"
if "SPARK_HOME" in os.environ:
    del os.environ["SPARK_HOME"]

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegressionModel

spark = SparkSession.builder \
    .appName("LiveHealthMonitoring") \
    .master("local[*]") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

current_dir = os.path.dirname(os.path.abspath(__file__))
trained_model = LogisticRegressionModel.load(os.path.join(current_dir, "models", "health_monitoring_model"))

schema = StructType([
    StructField("heart_rate_bpm", DoubleType(), True),
    StructField("saturasi_oksigen", DoubleType(), True),
    StructField("gejala_pusing", DoubleType(), True)
])

input_dir = os.path.join(current_dir, "input_stream")
streaming_df = spark.readStream.schema(schema).json(input_dir)

assembler = VectorAssembler(
    inputCols=["heart_rate_bpm", "saturasi_oksigen", "gejala_pusing"],
    outputCol="features"
)
featurized_stream = assembler.transform(streaming_df)

prediction_df = trained_model.transform(featurized_stream)
result_df = prediction_df.select("heart_rate_bpm", "saturasi_oksigen", "gejala_pusing", "prediction")

output_dir = os.path.join(current_dir, "output_data")
checkpoint_dir = os.path.join(current_dir, "checkpoint")
os.makedirs(output_dir, exist_ok=True)
os.makedirs(checkpoint_dir, exist_ok=True)

query = result_df.writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("path", output_dir) \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

query.awaitTermination()