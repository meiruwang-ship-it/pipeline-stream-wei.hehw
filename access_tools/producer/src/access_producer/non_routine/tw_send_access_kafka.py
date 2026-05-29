'''
Author: wei.hehw
Date: 2026-05-11 11:36:44
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:36:46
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

sc: SparkConf = SparkConf()
scontext: SparkContext = SparkContext()
spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()

import datetime

now = datetime.datetime.now()
date_string = now.strftime("%Y%m%d-%H%M")
print("version:"+str(date_string))

parser = argparse.ArgumentParser()
parser.add_argument('--batch_size', type=str, required=True, help='send kafka batch size')
parser.add_argument('--execute_env', type=str, required=True, help='test/prod')
args = parser.parse_args()
BITCH_SIZE = args.batch_size
EXECUTE_ENV = args.execute_env

batch_size = BITCH_SIZE  # 每批次的记录数量
send_interval = 1  # 发送间隔，单位为秒
######################## 1.不控制速度发数方式 ##################################
#bootstrap_servers = "di-kafka-at01-bg1-bootstrap01-airtrunk-sg.data-infra.shopee.io:9093,di-kafka-at01-bg1-bootstrap02-airtrunk-sg.data-infra.shopee.io:9093,di-kafka-at01-bg1-bootstrap03-airtrunk-sg.data-infra.shopee.io:9093"
#topic = "map_poi_access"
#
## bootstrap_servers = "di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093"
## topic = "map_poi_access_test"
#
#options = {
#    "kafka.sasl.jaas.config": """org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";""",
#    "kafka.sasl.mechanism": "PLAIN",
#    "kafka.security.protocol" : "SASL_PLAINTEXT",
#    "kafka.bootstrap.servers": bootstrap_servers,
#    "topic": topic,
#}
#
#def writeToKafka(df):
#    df.coalesce(1).selectExpr("to_json(struct(*)) AS value")\
#        .write \
#        .format("kafka") \
#        .options(**options) \
#        .save()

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

sasl_mechanism = 'PLAIN'
sasl_plain_username = 'map_poi'
sasl_plain_password = '1qYevsICJePB'

def create_producer():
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
    print(f"Message sent successfully to {record_metadata.topic} partition {record_metadata.partition} offset {record_metadata.offset}")

def on_send_error(excp):
    print(f"Error while sending message: {excp}")

def send_partition_to_kafka(iterator, batch_size, send_interval, topic):
    producer = create_producer()  # 在每个分区中创建 KafkaProducer 实例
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
    rdd = df.rdd
    rdd.repartition(4).foreachPartition(lambda iterator: send_partition_to_kafka(iterator, batch_size, send_interval, topic))

############################### 250506全量重刷 #####################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TW/source=google')\
#     .filter(~F.col("grass_date").isin('2024-09-22_english', '2024-09-22_non_english'))\
#     .filter(F.col('grass_date')>='2024-09-22')\
#     .filter(F.col('grass_date')<='2025-05-05')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("TW"))\
#     .withColumn("version",F.lit(date_string + "_google"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TW/source=user')\
#     .filter(F.col('grass_date')>='2024-09-15')\
#     .filter(F.col('grass_date')<='2025-04-27')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("TW"))\
#     .withColumn("version",F.lit(date_string + "_user"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TW/source=spx_driver')\
#     .filter(F.col('grass_date')>='2024-09-24')\
#     .filter(F.col('grass_date')<='2025-05-05')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("TW"))\
#     .withColumn("version",F.lit(date_string + "_spx_driver"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################### 251021 poi_name带括号数据重刷 #####################################
SQL = '''
select t2.*
from 
(
    select 
        pp_id,
        regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id,
        common_info.source_name source
    from map_poi.app_pipeline_parse_map_poi__pp_layer_d
    where region = 'TW'
        and grass_date = '2025-05-15'
        and place_type = 0
        and REGEXP_LIKE(poi_info.name_info.name['tw'],'[()）（]')
) t1 
left join 
(
    select *
    from map_poi.map_pipeline_after_preprocess_df
    where region = 'TW'
        and grass_date = '2025-05-05'
) t2 
on t1.unique_id = t2.unique_id
where t2.unique_id is not null
'''
df = spark.sql(SQL)\
          .withColumn("version",F.lit(date_string))\
          .select("content_str","region","source","version")
print("_count: ", df.count())
send_df_to_kafka(df, batch_size, send_interval, topic)

