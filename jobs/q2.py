import json, urllib.request
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("q2").getOrCreate()
s.sparkContext.setLogLevel("WARN")
sc = s.sparkContext
s.range(100).repartition(4).groupBy("id").count().collect()
base = sc.uiWebUrl
app = sc.applicationId
print("UIURL:", base, "APP:", app)
paths = ["/json/", f"/api/v1/applications/{app}", f"/api/v1/applications/{app}/jobs",
         f"/api/v1/applications/{app}/stages?status=COMPLETE", "/api/v1/applications"]
for p in paths:
    try:
        with urllib.request.urlopen(base + p, timeout=15) as r:
            raw = r.read()
        print(f"OK {p} -> {len(raw)}b head={raw[:60]!r}")
    except Exception as e:
        print(f"FAIL {p} {type(e).__name__} {str(e)[:120]}")
s.stop()
