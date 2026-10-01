import json, urllib.request
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("q3").getOrCreate()
s.sparkContext.setLogLevel("WARN")
sc = s.sparkContext
s.range(200000).repartition(4).groupBy((s.range(200000).repartition(4).id % 7)).count().collect()
m = json.load(urllib.request.urlopen("http://spark-master:8080/json/", timeout=15))
for w in m["workers"]:
    d = json.load(urllib.request.urlopen(f"http://{w['host']}:8081/json/", timeout=15))
    print("WORKER", w["id"], "state", w["state"], "cores", w["cores"], "mem", w["memory"])
    print("  executors:", json.dumps(d.get("executors"))[:300])
    print("  finishedexecutors:", json.dumps(d.get("finishedexecutors"))[:300])
s.stop()
