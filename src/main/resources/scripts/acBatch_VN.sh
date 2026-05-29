#
#发送VN数据
#必须替换为自己的账户、密码，否则在大数据系统中无法停止任务
user='jamestao.yang'
password=''

curl -v --data '{"file": "s3a://map-poi/wei.hehw/send_data_VN.py",
	"executorMemory": "8g",
    "conf": {
		"spark.yarn.queue":"map-dev",
		"spark.jars.packages":"org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2",
		"spark.dynamicAllocation.enabled":"true",
		"spark.executor.instances": "8",
		"spark.dynamicAllocation.initialExecutors":"8",
		"spark.dynamicAllocation.minExecutors": "8",
		"spark.dynamicAllocation.maxExecutors": "8",
		"spark.executor.cores": "1",
		"spark.yarn.dist.archives": "hdfs://R2/projects/regdev_geo/poi/vincent/poi_data_processing_2.1.0.tar.gz#enviroment",
		"spark.pyspark.python": "./enviroment/bin/python",
		"spark.s3a.enabled": "true",
		"spark.hadoop.fs.s3a.path.style.access": "true",
		"spark.hadoop.fs.s3a.bucket.map-poi.access.key": "'${user}'",
		"spark.hadoop.fs.s3a.bucket.map-poi.secret.key": "'${password}'",
		"spark.hadoop.fs.s3a.bucket.map-poi.endpoint": "https://s3g.data-infra.shopee.io",
		"spark.krysparkmonitoroserializer.buffer.max": "256m",
		"spark.default.parallelism": "8"
	}}' \
-H "Content-Type: application/json" http://${user}:${password}@livy-rest.data-infra.shopee.io/batches
