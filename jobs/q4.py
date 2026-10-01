import json, urllib.request
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.appName("q4").getOrCreate()
s.sparkContext.setLogLevel("WARN")
df = s.range(200000).repartition(4).withColumn("k", F.col("id") % 7)
df.groupBy("k").count().collect()
m = json.load(urllib.request.urlopen("http://spark-master:8080/json/", timeout=15))
for w in m["workers"]:
    d = json.load(urllib.request.urlopen("http://%s:8081/json/" % w["host"], timeout=15))
    print("WORKER", w["id"], "state", w["state"], "cores", w["cores"], "mem", w["memory"])
    print("  EXECUTORS", json.dumps(d.get("executors"))[:400])
    print("  FINISHED", json.dumps(d.get("finishedexecutors"))[:400])
s.stop()
