from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("batch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = spark.read.json("/data/Historical_Data/app_logs.jsonl").cache()
n_raw = raw.count()
has_c = "_corrupt_record" in raw.columns
n_bad = raw.filter(F.col("_corrupt_record").isNotNull()).count() if has_c else 0
ok = raw.filter(F.col("_corrupt_record").isNull()) if has_c else raw

clean = (ok.filter("log_id is not null and app_name is not null and timestamp is not null")
  .withColumn("ts", F.to_timestamp("timestamp"))
  .withColumn("rt", F.col("response_time_ms").cast("int"))
  .withColumn("st", F.col("http_status").cast("int"))
  .filter(F.col("ts").isNotNull() & F.col("rt").between(0, 60000) & F.col("st").between(100, 599))
  .dropDuplicates(["log_id"])).cache()
print(f"QUALITE : lus={n_raw} malformes={n_bad} propres={clean.count()}")

print("=== 1. AGREGATION : PII par application x type ===")
pii = clean.filter("contains_pii = true").select("app_name", F.explode("pii_labels").alias("pii_type"))
pii.groupBy("app_name", "pii_type").count().orderBy(F.desc("count")).show(25, False)

# Score de risque 

poids = {"CREDITCARDNUMBER": 10, "IBAN": 8, "SSN": 8, "PHONENUMBER": 4, "EMAIL": 3, "IP": 3, "IPV4": 3, "IPV6": 3}
m = F.create_map([F.lit(x) for kv in poids.items() for x in kv])
(pii.withColumn("w", F.coalesce(m[F.col("pii_type")], F.lit(1)))
    .groupBy("app_name").agg(F.sum("w").alias("score_risque"), F.count("*").alias("fuites"))
    .orderBy(F.desc("score_risque")).show(20, False))
print("=== 2. TEMPOREL : evolution quotidienne et pics ===")
daily = (clean.withColumn("jour", F.to_date("ts")).groupBy("jour")
  .agg(F.count("*").alias("logs"), F.sum(F.col("contains_pii").cast("int")).alias("logs_pii")).orderBy("jour"))
s = daily.agg(F.avg("logs_pii").alias("m"), F.stddev("logs_pii").alias("s")).first()
daily.withColumn("pic", F.col("logs_pii") > F.lit(s["m"]) + 2 * F.lit(s["s"])).show(50, False)

print("=== 3. QUALITE : comparaison avec le manifest ===")
print("nuls log_id/timestamp/app_name :", [ok.filter(F.col(c).isNull()).count() for c in ["log_id", "timestamp", "app_name"]])
print("dates invalides :", ok.filter(F.col("timestamp").isNotNull() & F.to_timestamp("timestamp").isNull()).count())

# Donnees du graphe 

(clean.filter("contains_pii = true").select("log_id", "app_name", "server_name", "pii_labels")
  .write.mode("overwrite").json("/data/Graph_Data/clean_logs"))