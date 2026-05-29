'''
Author: wei.hehw
Date: 2026-05-20 16:49:42
LastEditors: wei.hehw
LastEditTime: 2026-05-20 16:49:45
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

conf = SparkConf()
spark = SparkSession \
                .builder \
                .config(conf=conf) \
                .enableHiveSupport() \
                .getOrCreate()
sc = spark.sparkContext

import datetime
now = datetime.datetime.now()
date_string = now.strftime("%Y%m%d-%H%M")

EXECUTE_ENV = 'prod' # 指定环境
batch_size = 200  # 每批次的记录数量
send_interval = 1  # 发送间隔，单位为秒

bootstrap_servers = []
topic = ''
if EXECUTE_ENV == 'test':
    bootstrap_servers=[
        'di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093',
        'di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093',
        'di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093'
    ]
    topic = "map_poi.access_high_priority_test"
elif EXECUTE_ENV == 'prod':
    bootstrap_servers=[
        'di-kafka-at01-bg1-bootstrap01-airtrunk-sg.data-infra.shopee.io:9093',
        'di-kafka-at01-bg1-bootstrap02-airtrunk-sg.data-infra.shopee.io:9093',
        'di-kafka-at01-bg1-bootstrap03-airtrunk-sg.data-infra.shopee.io:9093'
    ]
    topic = "map_poi.access_high_priority"

sasl_mechanism = 'PLAIN'
sasl_plain_username = 'map_poi'
sasl_plain_password = '1qYevsICJePB'

def send_partition_to_kafka(iterator, batch_size, send_interval, topic):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism=sasl_mechanism,
        sasl_plain_username=sasl_plain_username,
        sasl_plain_password=sasl_plain_password,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')  # 设置消息的序列化器
    )

    batch_data = []  # 用于存储批次数据
    for row in iterator:
        # 将 Row 对象转换为字典
        row_dict = row.asDict()

        batch_data.append(row_dict)

        # 当批次数据达到指定大小时，发送到 Kafka
        if len(batch_data) >= int(batch_size):
            for data in batch_data:
                producer.send(topic, value=data)

            batch_data = []

            # 控制发送间隔
            time.sleep(send_interval)

    # 发送剩余的数据
    if len(batch_data) > 0:
        for data in batch_data:
            producer.send(topic, value=data)

    producer.flush()
    producer.close()

def send_df_to_kafka(df, batch_size, send_interval, topic):
    rdd = df.rdd
    # 遍历分区发送数据到 Kafka
    rdd.repartition(4).foreachPartition(lambda iterator: send_partition_to_kafka(iterator, batch_size, send_interval, topic))


################################################## 需要改动的地方 ##################################################
REGION = "TH"
df = spark.read.parquet("/projects/regdev_geo/poi/vincent/th/fix_ad3_few_20251112")
################################################## 需要改动的地方 ##################################################
df = df.select(F.to_json(F.struct(df.columns)).alias("content_str"),
                F.lit("hot_fix").alias("source"),
                F.lit(REGION).alias("region"),
                F.lit(date_string).alias("version"))
df.cache()
print("发送量级: ", df.count())
send_df_to_kafka(df, batch_size, send_interval, topic)
sc.stop()
