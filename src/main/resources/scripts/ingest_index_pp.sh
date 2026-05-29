user='junqi.ge'
password='ka6bCj1YsLPa'
#第三个参数为all 注入index & pp     index  只注入index pp 只注入pp
curl -v --data '{"file": "hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/ingest_data_hbase.py",
	"args":["ID","2024-10-11","all"],
    "conf": {
		"spark.yarn.queue":"map-dev",
		"spark.dynamicAllocation.enabled":"true",
		"spark.dynamicAllocation.initialExecutors":"200",
		"spark.dynamicAllocation.minExecutors": "1",
		"spark.dynamicAllocation.maxExecutors": "200",
		"spark.executor.cores": "1",
		"spark.executor.memory": "6g",
		"spark.yarn.dist.archives": "hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/gjq_py36.tar.gz#environment",
		"spark.pyspark.python": "./environment/bin/python",
		"spark.krysparkmonitoroserializer.buffer.max": "256m",
		"spark.default.parallelism": "200"
	}}' \
-H "Content-Type: application/json" http://${user}:${password}@livy-rest.data-infra.shopee.io/batches
