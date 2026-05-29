'''
Author: wei.hehw
Date: 2026-05-11 11:34:45
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:34:47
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

sc: SparkConf = SparkConf()
scontext: SparkContext = SparkContext()
spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()

import datetime

now = datetime.datetime.now()
date_string = now.strftime("%Y%m%d-%H%M")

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
    rdd.repartition(2).foreachPartition(lambda iterator: send_partition_to_kafka(iterator, batch_size, send_interval, topic))

###################################### here ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=here')\
#                         .filter(F.col("grass_date") <= '2023-07-24')\
#                         .withColumn("source",F.lit("here"))\
#                         .withColumn("region",F.lit("MY"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)
#
######################################## google ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=google')\
#                         .filter(F.col("grass_date") <= '2023-07-24')\
#                         .withColumn("source",F.lit("google"))\
#                         .withColumn("region",F.lit("MY"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

###################################### user ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=user')\
#                         .filter(F.col("grass_date") <= '2023-07-24')\
#                         .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("MY"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

####################################### 1024 user ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=user')\
#                         .filter(F.col("grass_date") <= '2023-09-30')\
#                         .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("MY"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### here ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=here')\
#                         .filter(F.col("grass_date") <= '2023-07-24')\
#                         .withColumn("source",F.lit("here"))\
#                         .withColumn("region",F.lit("MY"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)
# #
# ######################################## google ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=google')\
#                         .filter(F.col("grass_date") <= '2023-10-29')\
#                         .withColumn("source",F.lit("google"))\
#                         .withColumn("region",F.lit("MY"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1024 admin_filled ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=admin_filled/grass_date=1970-12-32')\
#                        .withColumn("source",F.lit("admin_filled"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ####################################### 1024 foody ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=foody')\
#                        .filter(F.col("grass_date") <= '2023-09-30')\
#                        .withColumn("source",F.lit("foody"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1024 spx ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=spx_driver')\
#                         .filter(F.col("grass_date") <= '2023-09-30')\
#                        .withColumn("source",F.lit("spx_driver"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ####################################### 1024 user增量 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=user')\
#                         .filter(F.col("grass_date") > '2023-07-24' and F.col("grass_date") <= '2023-09-30')
#                        .withColumn("source",F.lit("user"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1114 user fix ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_filter_20231114/source=user')\
#                        .withColumn("source",F.lit("user"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1114 spx fix ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_filter_20231114/source=spx_driver')\
#                        .withColumn("source",F.lit("spx_driver"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ####################################### 1114 foody fix ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_filter_20231114/source=foody')\
#                        .withColumn("source",F.lit("foody"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ####################################### 1116 foody_aggregate ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/map_pipeline_after_preprocess_df/region=MY/source=foody_aggregate/grass_date=1970-12-32')\
#                        .withColumn("source",F.lit("foody_aggregate"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ####################################### 1116 foody_no_aggregate ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/map_pipeline_after_preprocess_df/region=MY/source=foody_no_aggregate/grass_date=1970-12-32')\
#                        .withColumn("source",F.lit("foody_no_aggregate"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1123 user fix ad5 28572641 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_filter_20231122_v2/source=user')\
#                        .withColumn("source",F.lit("user"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1123 google fix ad5 3590143 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_filter_20231122_v2/source=google')\
#                        .withColumn("source",F.lit("google"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1123 here fix ad5 181756 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_filter_20231122_v2/source=here')\
#                        .withColumn("source",F.lit("here"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1123 admin_filled fix ad5 16070######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_filter_20231122_v2/source=admin_filled')\
#                        .withColumn("source",F.lit("admin_filled"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1124 spx fix ad3 41711167 ######################################################
# df = spark.read.parquet('/projects/regdev_geo/poi/vincent/poi/my/fix_spx_admin3_20231116')\
#                        .withColumn("source",F.lit("spx_driver"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1124 foody fix ad3 5487614 ######################################################
# df = spark.read.parquet('/projects/regdev_geo/poi/vincent/poi/my/fix_foody_admin3_20231116')\
#                        .withColumn("source",F.lit("foody"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

####################################### 1124 ul_fill_coordinates 3693072 ######################################################
# df = spark.read.parquet('/projects/map_poi/hdfs/dev/junqi.ge/my_fill_coordinates')\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 1124 interpolation 6084154 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/map_pipeline_after_preprocess_df/region=MY/source=interpolation/grass_date=2023-11-16-filtered_2')\
#                        .withColumn("source",F.lit("interpolation"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

######################################## 240115 google增量 396691 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=google/grass_date=20231030-20240114')\
#                         .withColumn("source",F.lit("google"))\
#                         .withColumn("region",F.lit("MY"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240115 user增量 5816902 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=user/grass_date=20231031-20240107')\
#                        .withColumn("source",F.lit("user"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240115 foody增量 614131 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=foody/grass_date=20231001-20240114')\
#                        .withColumn("source",F.lit("foody"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240115 spx增量 3730997 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=spx_driver/grass_date=20231001-20240114')\
#                        .withColumn("source",F.lit("spx_driver"))\
#                        .withColumn("region",F.lit("MY"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ####################################### 240131 google_crawler 16401001 ######################################################
# df = spark.read.parquet('/projects/map_poi/hdfs/dev/junqi.ge/my_crawler_for_send_0131')\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240131 google 6577732 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-4'
#     and source = 'google'
#     and latitude is not null 
#     and longitude is not null 
#     and  latitude != '' 
#     and  longitude != ''
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240131 here 3239873 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-2'
#     and source = 'here'
#     and latitude is not null 
#     and longitude is not null 
#     and  latitude != '' 
#     and  longitude != ''
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240201 interpolation 6084124 ######################################################
# SQL = '''
#     select 
#        content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-1'
#     and source = 'interpolation'
#     and latitude is not null 
#     and longitude is not null 
#     and latitude != '' 
#     and longitude != ''
#     and latitude != '0.0'
#     and longitude != '0.0'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240201 ul_fill_coordinates 3693072 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-1'
#     and source = 'ul_fill_coordinates'
#     and latitude is not null 
#     and longitude is not null 
#     and latitude != '' 
#     and longitude != ''
#     and latitude != '0.0'
#     and longitude != '0.0'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)


####################################### 240201 user 110600724 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-5'
#     and source = 'user'
#     and latitude is not null 
#     and longitude is not null 
#     and latitude != '' 
#     and longitude != ''
#     and latitude != '0.0'
#     and longitude != '0.0'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ####################################### 240202 admin_filled 958540 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-2'
#     and source = 'admin_filled'
#     and latitude is not null 
#     and longitude is not null 
#     and latitude != '' 
#     and longitude != ''
#     and latitude != '0.0'
#     and longitude != '0.0'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # # ####################################### 240202 foody 5036198 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-3'
#     and source = 'foody'
#     and latitude is not null 
#     and longitude is not null 
#     and latitude != '' 
#     and longitude != ''
#     and latitude != '0.0'
#     and longitude != '0.0'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240202 spx 36189432 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY'
#     and grass_date = '2023-01-31-3'
#     and source = 'spx_driver'
#     and latitude is not null 
#     and longitude is not null 
#     and latitude != '' 
#     and longitude != ''
#     and latitude != '0.0'
#     and longitude != '0.0'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240714 grab 6050528 ######################################################
# for i in range(0,4):
#     # 生成的字符串始终包含5位数字，并在不足5位时用0填充
#     p = '{:05d}'.format(i)
#     path = f'hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/my_grab_ods_0710/part-{p}-3ff23b6e-6840-45b0-84a1-4d908dadca5d-c000.zstd.parquet'
#     print(path)
#     df = spark.read.parquet(path)\
#         .withColumn("version",F.lit(date_string))\
#         .select("content_str","region","source","version")
#     print("count: ", df.count())
#     send_df_to_kafka(df, batch_size, send_interval, topic)


############################ 25.08.14 入my增量 28958802 ###################################
# SQL = '''
# select
#     t1.*
# from (
#     select * from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY' and grass_date = '2025-08-11'
# ) t1 
# left join 
# (
#     select * from map_poi.map_pipeline_after_preprocess_df
#     where region = 'MY' and grass_date = '2024-03-22'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.09.26 入myGrab增量V1 185589 ###################################
# SQL = """
# select * from dev_map_poi.my_grab_ods_0925_with_polygon_1;
# """
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.09.26 入myGrab增量V2 149638 ###################################
# SQL = """
# select * from dev_map_poi.my_grab_ods_0925_with_polygon_2;
# """
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.10.14 入myGoogle新增数据及更新数据 2897227 ###################################
# SQL = """
# select * from dev_map_poi.google_incre_my_251013_version;
# """
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.11.07 入myWaze数据 14762857 ###################################
# SQL = (f"""
# select to_json(struct(
# name,
# cleanname,
# address,
# venueid,
# lat,
# lng)) as content_str,
# "waze" as source,
# "MY" as region
# from dev_map_poi.waze_my_0605_1000w_result;
# """)
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.12.10 入myWaze新增数据 1225969 ###################################
# SQL = '''
# SELECT 
#   to_json(struct(
#     name,
#     cleanname,
#     address,
#     venueid,
#     lat,
#     lng
#   )) AS content_str,
#   "MY" AS region,
#   "waze" AS source
# FROM (
#   SELECT t1.*
#   FROM (
#     SELECT * 
#     FROM dev_map_poi.waze_my_1127_1000w_result
#     WHERE address LIKE '%Malaysia%'
#   ) t1
#   LEFT ANTI JOIN (
#     SELECT substr(ods_id, 7) AS ods_id 
#     FROM map_poi.dwd_pipeline_id_mapping_daily
#     WHERE region = "MY"
#       AND grass_date = "2025-12-09"
#       AND source = 'waze'
#   ) t2 ON t1.venueid = t2.ods_id
# ) t3;
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")

# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)
############################ 2512298 入GoogleQ4增量及更新数据1973844 ###################################
# SQL = """
# select * from dev_map_poi.google_incre_my_20251218_normal;
# """
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260104 入GrabQ4增量及更新数据929765 ############################################################
# SQL = """
# select * from dev_map_poi.my_grab_ods_1230_with_polygon;
# """
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260321 聚合es超时重发 ############################################################
SQL = '''
    select *
    from map_poi.map_pipeline_after_preprocess_df
    where region = 'MY' and grass_date = '2026-03-07'
    and unique_id in (
        select 
            substr(extra_info['ods_id'], 7) as ods_id
        from map_poi.app_pipeline_parse_map_poi__pp_layer_d
        where region = 'MY'
        and grass_date = '2026-03-11'
        and array_contains(map_keys(extra_info), 'aggregate_failed')
)
'''
df = spark.sql(SQL)\
    .withColumn("version",F.lit(date_string + "_agg"))\
    .select("content_str","region","source","version")
cnt = df.count()
print("df count: " + str(cnt))
print("date_string: " + date_string)
send_df_to_kafka(df, batch_size, send_interval, topic)