'''
Author: wei.hehw
Date: 2026-05-11 11:43:45
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:43:47
Description: 请填写简介
'''
import json
from copy import deepcopy
import sys
import pyspark.sql.types as T
from pyspark import SparkContext, SparkConf
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from kafka import KafkaProducer
import time
import argparse
from pyspark import StorageLevel
from py4j.java_gateway import java_import

# 初始化 Spark 配置和上下文
sc: SparkConf = SparkConf()
scontext: SparkContext = SparkContext()
spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()

# 只保留模块导入
import datetime
from datetime import timedelta
import datetime

now = datetime.datetime.now()
date_string = now.strftime("%Y%m%d-%H%M")

# 脚本说明
"""
此脚本用于从 HDFS 读取数据并发送到 Kafka 主题。
支持多个数据源（user, google, spx_driver, foody）和地区（ID, PH 等）。
支持单region单source、多region多source的处理模式。
支持不同region配置不同的source列表。
脚本通过批量处理来控制发送速率并确保可靠的数据传输。
"""

# 命令行参数解析
parser = argparse.ArgumentParser()
parser.add_argument('--batch_size', type=str, required=True, help='每批次发送的记录数量')
parser.add_argument('--partition_size', type=str, required=True, help='并行度')
parser.add_argument('--execute_env', type=str, required=True, help='运行环境：test 或 prod')
parser.add_argument('--grass_date', type=str, required=True, help='要处理的数据日期')
parser.add_argument('--region', type=str, required=False, help='单个地区代码（例如：ID, PH）')
args = parser.parse_args()

BATCH_SIZE = args.batch_size
EXECUTE_ENV = args.execute_env
GRASS_DATE = args.grass_date
PARTITION_SIZE = args.partition_size
REGION = args.region


# 打印执行参数
print("params: ")
print("env: ", EXECUTE_ENV)
print("batch size: ", BATCH_SIZE)
print("grass date: ", GRASS_DATE)
print("region: ", REGION)

# Kafka 配置参数
batch_size = BATCH_SIZE  # 每批次的记录数量
send_interval = 1  # 发送间隔，单位为秒


###
## 这个脚本会被worflow里面的例行任务用到，注意不要随意改动
##

####################### 2.控制速度发数方式 ##########################
bootstrap_servers = []
topic = ''
if EXECUTE_ENV == 'test':
    bootstrap_servers=[
        'di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093',
        'di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093',
        'di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093'
    ]
    topic = "map_poi_access_test"
elif EXECUTE_ENV == 'prod':
    bootstrap_servers=[
        'di-kafka-at01-bg1-bootstrap01-airtrunk-sg.data-infra.shopee.io:9093',
        'di-kafka-at01-bg1-bootstrap02-airtrunk-sg.data-infra.shopee.io:9093',
        'di-kafka-at01-bg1-bootstrap03-airtrunk-sg.data-infra.shopee.io:9093'
    ]
    topic = "map_poi_access"

# Kafka 认证配置
sasl_mechanism = 'PLAIN'
sasl_plain_username = 'map_poi'
sasl_plain_password = '1qYevsICJePB'

def create_producer():
    """
    创建并返回一个配置好的 Kafka 生产者实例。
    包含认证和序列化配置。
    """
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism=sasl_mechanism,
        sasl_plain_username=sasl_plain_username,
        sasl_plain_password=sasl_plain_password,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all'
    )
    print("Producer configuration:", producer.config)
    return producer

def on_send_success(record_metadata):
    """
    消息发送成功的回调函数。
    记录已发送消息的主题、分区和偏移量。
    """
    print(f"Message sent successfully to {record_metadata.topic} partition {record_metadata.partition} offset {record_metadata.offset}")

def on_send_error(excp):
    """
    消息发送失败的回调函数。
    记录发送过程中发生的错误。
    """
    print(f"Error while sending message: {excp}")

def send_partition_to_kafka(iterator, batch_size, send_interval, topic):
    """
    处理数据分区并以批次方式发送到 Kafka。
    
    参数：
        iterator: 分区数据迭代器
        batch_size: 每批次发送的记录数
        send_interval: 批次发送间隔时间
        topic: 目标 Kafka 主题
    """
    producer = create_producer()
    batch_data = []

    for row in iterator:
        row_dict = row.asDict()
        batch_data.append(row_dict)

        if len(batch_data) >= int(batch_size):
            for data in batch_data:
                producer.send(topic, value=data).add_callback(on_send_success).add_errback(on_send_error)

            batch_data = []
            time.sleep(send_interval)

    if len(batch_data) > 0:
        for data in batch_data:
            producer.send(topic, value=data).add_callback(on_send_success).add_errback(on_send_error)

    producer.flush()
    producer.close()  # 确保在每个分区处理完后关闭 producer

def send_df_to_kafka(df, batch_size, send_interval, topic):
    """
    通过分区处理将 DataFrame 发送到 Kafka。
    
    参数：
        df: 要发送的 Spark DataFrame
        batch_size: 每批次的记录数
        send_interval: 批次发送间隔
        topic: 目标 Kafka 主题
    """
    rdd = df.rdd
    rdd.repartition(int(PARTITION_SIZE)).foreachPartition(lambda iterator: send_partition_to_kafka(iterator, batch_size, send_interval, topic))
print("version:"+date_string)
# google源
base_path = f"hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region={REGION}/source=google/grass_date={GRASS_DATE}"
print(base_path)
df = spark.read.parquet(base_path)\
                        .withColumn("source",F.lit("google"))\
                        .withColumn("region",F.lit("VN"))\
                        .withColumn("version",F.lit(date_string))
df = df.select("content_str","region","source","version")
print("google count: ", df.count())
send_df_to_kafka(df, batch_size, send_interval, topic)

# 内部源
base_path = f"hdfs://R2/projects/map_poi/hive/dev_map_poi/pipeline_ods_preprocess_vn/region={REGION}/grass_date={GRASS_DATE}"
print(base_path)
df = spark.read.parquet(base_path)\
                        .withColumn("source",F.col("source_name"))\
                        .withColumn("region",F.lit("VN"))\
                        .withColumn("version",F.lit(date_string))
df = df.select("content_str","region","source","version")
print("内部源 count: ", df.count())
send_df_to_kafka(df, batch_size, send_interval, topic)

