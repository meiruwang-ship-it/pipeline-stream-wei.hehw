

RAM_USERNAME=""
RAM_PASSWORD=""

curl -v --data '{"file": "s3a://map-poi/lipeng/hdfs2hbase.py",
  "args":["--grass_date","2023-11-02"],
  "executorMemory": "8g",
    "conf": {
    "spark.yarn.queue":"map-dev",
    "spark.app.name":"hdfs2hbase",
    "spark.dynamicAllocation.enabled":"true",
    "spark.dynamicAllocation.initialExecutors":"50",
    "spark.dynamicAllocation.minExecutors": "50",
    "spark.dynamicAllocation.maxExecutors": "100",
    "spark.yarn.dist.archives": "hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hvenv.tar.gz#environment",
    "spark.pyspark.python": "./environment/bin/python",
    "spark.s3a.enabled": "true",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.bucket.map-poi.access.key": "'${RAM_USERNAME}'",
    "spark.hadoop.fs.s3a.bucket.map-poi.secret.key": "'${RAM_PASSWORD}'",
    "spark.hadoop.fs.s3a.bucket.map-poi.endpoint": "https://s3g.data-infra.shopee.io",
    "spark.krysparkmonitoroserializer.buffer.max": "256m",
    "spark.default.parallelism": "800",
    "spark.jars": "hdfs://R2/projects/map_poi/hdfs/dev/lipeng/jar-packages/*.jar",
    "spark.executor.cores": "4"
  }}' \
-H "Content-Type: application/json" http://${RAM_USERNAME}:${RAM_PASSWORD}@livy-rest.data-infra.shopee.io/batches