user='jamestao.yang'
password='R7Lip323U7wy'
#修改脚本为指定国家 如 ingest_es_my  目前支持my vn br id
#修改参数 第一个为国家 如 MY VN  第二个为grass_date 第三个为索引名
curl -v --data '{"file": "hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/ingest_es_ph.py",
	"args":["PH","2023-08-23","map_pipeline_index_ph"],
    "conf": {
		"spark.yarn.queue":"map-dev",
		"spark.dynamicAllocation.enabled":"true",
		"spark.dynamicAllocation.initialExecutors":"300",
		"spark.dynamicAllocation.minExecutors": "1",
		"spark.dynamicAllocation.maxExecutors": "600",
		"spark.executor.cores": "1",
		"spark.executor.memory": "4g",
		"spark.jars":"hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/jars/*",
		"spark.yarn.dist.archives": "hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/gjq_py36.tar.gz#environment",
		"spark.pyspark.python": "./environment/bin/python",
		"spark.krysparkmonitoroserializer.buffer.max": "256m",
		"spark.default.parallelism": "600"
	}}' \
-H "Content-Type: application/json" http://${user}:${password}@livy-rest.data-infra.shopee.io/batches