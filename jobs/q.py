import json, urllib.request
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("q").getOrCreate()
s.sparkContext.setLogLevel("WARN")
sc = s.sparkContext
s.range(100).repartition(4).groupBy("id").count().collect()
print("UIURL:", sc.uiWebUrl)
for suffix in ("/json/", "/api/v1/applications"):
    url = sc.uiWebUrl + suffix
    try:
        with urllib.request.urlopen(url, timeout=15) as r:
            d = json.load(r)
        if suffix == "/json/":
            print("APPJSON executors:", json.dumps(d.get("executors"), indent=1)[:600])
        else:
            print("APPAPI apps:", [a.get("id") for a in d])
    except Exception as e:
        print("FAIL", suffix, type(e).__name__, str(e)[:150])
s.stop()
