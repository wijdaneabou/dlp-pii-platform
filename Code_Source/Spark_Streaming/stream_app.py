from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("streaming").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
S = T.StringType()
schema = T.StructType([T.StructField(c, S) for c in
    ["event_id", "event_type", "app_name", "server_name", "pii_count", "response_time_ms", "event_time", "_corrupt_record"]])

raw = (spark.readStream.schema(schema).option("mode", "PERMISSIVE")
       .option("columnNameOfCorruptRecord", "_corrupt_record").option("maxFilesPerTrigger", 5)
       .json("/data/Streaming_Data/incoming"))
ev = (raw.withColumn("ts", F.to_timestamp("event_time"))
         .withColumn("rt", F.col("response_time_ms").cast("int"))
         .withColumn("pii", F.col("pii_count").cast("int")))
ok = (F.col("_corrupt_record").isNull() & F.col("event_id").isNotNull() & F.col("ts").isNotNull()
      & F.col("rt").between(0, 60000) & F.col("event_type").isin("pii_detected", "access", "error"))

def process(df, bid):
    df.persist()
    total = df.count()
    good = df.filter(ok).dropDuplicates(["event_id"])
    n_good = good.count()
    bad = df.filter(~ok)
    n_bad = bad.count()
    bad.select("event_id", "event_type", "event_time", "response_time_ms").write.mode("append").json("/data/Streaming_Data/rejected")
    good.select("event_id", "event_type", "app_name", "server_name", "pii", "rt", "ts").write.mode("append").json("/data/Streaming_Data/valid")
    print(f"BATCH {bid} recus={total} valides={n_good} rejetes={n_bad} doublons={total - n_good - n_bad}", flush=True)
    df.unpersist()

q1 = (ev.writeStream.foreachBatch(process)
      .option("checkpointLocation", "/data/Streaming_Data/checkpoint/events")
      .trigger(processingTime="5 seconds").start())



agg = (ev.filter(ok).withWatermark("ts", "10 minutes").dropDuplicates(["event_id"])
       .groupBy(F.window("ts", "1 minute"), "event_type")
       .agg(F.count("*").alias("evenements"), F.sum("pii").alias("pii_total"), F.round(F.avg("rt"), 1).alias("rt_moyen")))
q2 = (agg.writeStream.outputMode("update").format("console").option("truncate", "false")
      .option("checkpointLocation", "/data/Streaming_Data/checkpoint/agg")
      .trigger(processingTime="10 seconds").start())

spark.streams.awaitAnyTermination()