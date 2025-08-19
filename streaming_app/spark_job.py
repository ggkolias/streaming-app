import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, avg, window, to_json, round
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType


def parse_args():
	p = argparse.ArgumentParser(description="Spark Structured Streaming: 1-min avg per sensor")
	p.add_argument("--bootstrap-servers", default="localhost:9092")
	p.add_argument("--input-topic", default="sensor-input")
	p.add_argument("--output-topic", default="sensor-output")
	p.add_argument("--watermark", default="2 minutes", help="Allowed lateness (e.g., '2 minutes')")
	return p.parse_args()


def main():
	args = parse_args()

	# Build Spark session
	spark = (
		SparkSession.builder
			.appName("sensor-avg-1min")
			.config("spark.sql.shuffle.partitions", "4")
			.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
			.getOrCreate()
	)
	spark.sparkContext.setLogLevel("WARN")

	schema = StructType([
		StructField("sensorId", StringType()),
		StructField("value", DoubleType()),
		StructField("timestamp", LongType()),  # ms since epoch
	])

	raw = (
		spark.readStream.format("kafka")
			.option("kafka.bootstrap.servers", args.bootstrap_servers)
			.option("subscribe", args.input_topic)
			.option("startingOffsets", "earliest")
			.load()
	)

	parsed = (
		raw.select(from_json(col("value").cast("string"), schema).alias("j"))
			.select("j.*")
			.withColumn("eventTime", (col("timestamp") / 1000).cast("timestamp"))
	)

	agg = (
		parsed
			.withWatermark("eventTime", args.watermark)
			.groupBy(window(col("eventTime"), "1 minute"), col("sensorId"))
			.agg(round(avg("value"), 2).alias("averageValue"))
			.select(
				col("sensorId").alias("sensorId"),
				(col("window.start").cast("long") * 1000).alias("windowStart"),
				(col("window.end").cast("long") * 1000).alias("windowEnd"),
				col("averageValue").alias("averageValue"),
			)
	)

	output = (
		agg.selectExpr(
			"CAST(sensorId AS STRING) AS key",
			"to_json(named_struct('sensorId', sensorId, 'windowStart', windowStart, 'windowEnd', windowEnd, 'averageValue', averageValue)) AS value",
		)
			.writeStream
			.format("kafka")
			.option("kafka.bootstrap.servers", args.bootstrap_servers)
			.option("topic", args.output_topic)
			.option("checkpointLocation", "/tmp/spark-checkpoints")
			.outputMode("append")
			.start()
	)

	output.awaitTermination()


if __name__ == "__main__":
	main()
