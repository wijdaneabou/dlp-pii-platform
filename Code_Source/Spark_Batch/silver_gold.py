import re
from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("silver-gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Detection par regex
RX = [("EMAIL", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")),
      ("IP", re.compile(r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b|\b(?:[0-9A-Fa-f]{1,4}:){7}[0-9A-Fa-f]{1,4}\b")),
      ("CREDITCARD", re.compile(r"\b(?:\d{4}[ -]){3}\d{4}\b|\b\d{16}\b")),
      ("PHONE", re.compile(r"\+?\d[\d ().-]{7,}\d"))]

def detect(msg):
    if not msg:
        return ([], msg)
    taken, found = [], []
    for label, rx in RX:
        for m in rx.finditer(msg):
            s, e = m.span()
            if any(s < te and e > ts for ts, te in taken):
                continue
            taken.append((s, e)); found.append((label, s, e))
    found.sort(key=lambda x: x[1])
    masked = msg
    for label, s, e in sorted(found, key=lambda x: -x[1]):
        masked = masked[:s] + "[" + label + "]" + masked[e:]
    return (found, masked)

res_type = T.StructType([
    T.StructField("matches", T.ArrayType(T.StructType([
        T.StructField("label", T.StringType()), T.StructField("start", T.IntegerType()),
        T.StructField("end", T.IntegerType())]))),
    T.StructField("masked", T.StringType())])
detect_udf = F.udf(detect, res_type)

# ---------- Nettoyage ----------
raw = spark.read.json("/data/Historical_Data/app_logs.jsonl")
ok = raw.filter(F.col("_corrupt_record").isNull()) if "_corrupt_record" in raw.columns else raw
LEVELS = ["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]
APPS = ["payment-api", "auth-service", "crm", "mailer", "support-portal", "batch-export"]
clean = (ok.filter("log_id is not null and app_name is not null and timestamp is not null")
  .withColumn("ts", F.to_timestamp("timestamp"))
  .withColumn("response_time_ms", F.col("response_time_ms").cast("int"))
  .withColumn("http_status", F.col("http_status").cast("int"))
  .filter(F.col("ts").isNotNull() & F.col("response_time_ms").between(0, 60000) & F.col("http_status").between(100, 599))
  .dropDuplicates(["log_id"])
  .withColumn("log_level", F.upper(F.trim("log_level")))
  .withColumn("log_level", F.when(F.col("log_level").isin(LEVELS), F.col("log_level")).otherwise("UNKNOWN"))
  .withColumn("app_name", F.lower(F.trim("app_name")))
  .withColumn("app_name", F.when(F.col("app_name").isin(APPS), F.col("app_name")).otherwise("unknown"))
  .withColumn("truth_labels", F.expr(
     "array_distinct(filter(transform(pii_labels, x -> CASE WHEN x IN ('IP','IPV4','IPV6') THEN 'IP' "
     "WHEN x='PHONENUMBER' THEN 'PHONE' WHEN x='CREDITCARDNUMBER' THEN 'CREDITCARD' WHEN x='EMAIL' THEN 'EMAIL' END), y -> y IS NOT NULL))")))

# ---------- SILVER : donnees nettoyees + PII detectees ----------
d = detect_udf("message")
silver = (clean.withColumn("det", d)
  .withColumn("pii_matches", F.col("det.matches"))
  .withColumn("detected_labels", F.expr("array_distinct(transform(pii_matches, m -> m.label))"))
  .withColumn("detected_count", F.size("pii_matches")).cache())
silver_cols = ["log_id", "timestamp", "app_name", "environment", "server_name", "log_level", "http_status",
               "response_time_ms", "source_file", "line_number", "message", "language",
               "detected_labels", "detected_count", "pii_matches", "truth_labels"]
silver.select(*silver_cols).coalesce(1).write.mode("overwrite").json("/data/Silver")
print("SILVER lignes :", silver.count())

# ---------- GOLD : masquage + score de risque + alerte  ----------
gold = (silver.withColumn("masked_message", F.col("det.masked"))
  .withColumn("risk_score", F.expr("aggregate(transform(pii_matches, m -> CASE m.label WHEN 'CREDITCARD' THEN 10 "
                                   "WHEN 'PHONE' THEN 4 ELSE 3 END), 0, (a, b) -> a + b)"))
  .withColumn("risk_level", F.when(F.col("risk_score") == 0, "NONE").when(F.col("risk_score") < 4, "LOW")
              .when(F.col("risk_score") < 10, "MEDIUM").otherwise("HIGH"))
  .withColumn("alert", F.col("risk_score") >= 10))
gold_cols = ["log_id", "timestamp", "app_name", "environment", "server_name", "log_level", "source_file",
             "line_number", "language", "masked_message", "detected_labels", "detected_count", "pii_matches",
             "risk_score", "risk_level", "alert"]
gold.select(*gold_cols).coalesce(1).write.mode("overwrite").json("/data/Gold")
print("GOLD lignes :", gold.count())
gold.groupBy("risk_level").count().show()

# ---------- EVALUATION de la detection vs verite terrain ----------
print("=== Evaluation (par type, niveau log) ===")
for fam in ["EMAIL", "IP", "CREDITCARD", "PHONE"]:
    t, dd = F.array_contains("truth_labels", fam), F.array_contains("detected_labels", fam)
    r = silver.agg(F.sum((t & dd).cast("int")).alias("tp"), F.sum((~t & dd).cast("int")).alias("fp"),
                   F.sum((t & ~dd).cast("int")).alias("fn")).first()
    tp, fp, fn = r["tp"] or 0, r["fp"] or 0, r["fn"] or 0
    p = tp / (tp + fp) if tp + fp else 0.0
    rc = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * p * rc / (p + rc) if p + rc else 0.0
    print(f"{fam:11s} TP={tp} FP={fp} FN={fn} precision={p:.2f} rappel={rc:.2f} F1={f1:.2f}")