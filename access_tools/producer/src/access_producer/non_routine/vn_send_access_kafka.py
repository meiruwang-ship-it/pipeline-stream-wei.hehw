'''
Author: wei.hehw
Date: 2026-05-11 11:37:10
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:37:12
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
    rdd.repartition(4).foreachPartition(lambda iterator: send_partition_to_kafka(iterator, batch_size, send_interval, topic))

# ######################## 230807 hongyi提供 cluster_ratio > 0 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_aggregate/grass_date=2023-07-25')\
#                        .withColumn("source",F.lit("foody_aggregate"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))
#
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)
#
#
# ######################### 230807 hongyi提供 cluster_ratio = 0 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_no_aggregate/grass_date=2023-07-25')\
#                        .withColumn("source",F.lit("foody_no_aggregate"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))
#
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)
#
# ########################## 230810 hengmiao提供 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=ul_fill_coordinates/grass_date=2023-07-19')\
#                        .withColumn("source",F.lit("ul_fill_coordinates"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)
#
# ########################## 230811 hongyi提供 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=nopoint_interpolation/grass_date=2023-07-23')\
#                        .withColumn("source",F.lit("nonpoint_interpolation"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)
#
# ########################### 230811 hongyi提供 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=point_interpolation/grass_date=2023-08-09')\
#                        .withColumn("source",F.lit("point_interpolation"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ########################## 230817 user增量 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=user_230508_2')\
#                         .filter((F.col("grass_date") >= '2023-05-01') & (F.col("grass_date") <= '2023-07-31'))\
#                         .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ########################## 230818 描述信息 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/vn_describe_data')\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240227 google_crawler 14970329 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=google_crawler/grass_date=2024-02-27')\
#                         .withColumn("source",F.lit("google_crawler"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240227 user增量 17661138 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=user_240126/grass_date=20230831-20240121')\
#                         .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240227 user增量 1852783 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=user_240126')\
#                         .filter((F.col("grass_date") > '2024-01-21') & (F.col("grass_date") <= '2024-02-18'))\
#                         .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240227 google增量 1321756 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=google_240130/grass_date=20230610_20240225')\
#                         .withColumn("source",F.lit("google"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240227 spx_driver增量 25429898 存在大量坐标为空####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=spx_240130')\
#                         .filter((F.col("grass_date") > '2023-04-22') & (F.col("grass_date") <= '2024-01-29'))\
#                         .withColumn("source",F.lit("spx_driver"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ######################## 240228 foody_aggregate 297086 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_aggregate/grass_date=2024-02-28')\
#                        .withColumn("source",F.lit("foody_aggregate"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))

# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ######################### 240228 foody_no_aggregate 333805 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_no_aggregate/grass_date=2024-02-28')\
#                        .withColumn("source",F.lit("foody_no_aggregate"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))

# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################### 240229 spx增量 26300101####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=spx_driver_240228/grass_date=2024-02-28')\
#                         .withColumn("source",F.lit("spx_driver"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)


# # ########################## 240325 google_crawler 14970329 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=google_crawler/grass_date=2024-02-27')\
#                         .withColumn("source",F.lit("google_crawler"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240325 google带plus_code 878276 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN'
#     and grass_date = '2024-03-25-plus-code'
#     and source = 'google'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240423 foody_aggregate data  ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_aggregate/grass_date=2024-04-19')\
#                         .withColumn("source",F.lit("foody_aggregate"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240423 foody_no_aggregate data  ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_no_aggregate/grass_date=2024-04-19')\
#                         .withColumn("source",F.lit("foody_no_aggregate"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# print("data count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 240425 20240322 all source but foody_no_aggregate  ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN'
#     and grass_date = '2024-03-22'
#     and source = 'user'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("user source count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN'
#     and grass_date = '2024-03-22'
#     and source != 'foody_no_aggregate'
#     and source != 'user'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("other source(not user, not foody_no_aggregate) count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_no_aggregate/grass_date=2024-04-25')\
#                         .withColumn("source",F.lit("foody_no_aggregate"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# print("foody_no_aggregate count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)




# ####################################### (todo) 20240322 not user and not  foody_no_aggregate ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN'
#     and grass_date = '2024-03-22'
#     and source != 'foody_no_aggregate'
#     and source != 'user'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################## 240325 google_crawler 14970329 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/grab_for_send_0425')\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

########################## 240715 google_crawler id新增3280995 ####################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN'
#     and grass_date = '2024-07-15-1'
#     and source = 'google_crawler'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ########################## 240715 google_crawler fmt变化12896945 ####################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN'
#     and grass_date = '2024-07-15-2'
#     and source = 'google_crawler'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ########################### 241204 hongyi提供 插值数据 ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=point_interpolation/grass_date=2023-08-09')\
#                        .withColumn("source",F.lit("point_interpolation"))\
#                        .withColumn("region",F.lit("VN"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250703 grab ploygon入库 ###############################
# df = spark.sql("select * from dev_map_poi.vn_grab_ods_0702")\
#     .withColumn("source",F.lit("grab_crawler"))\
#     .withColumn("region",F.lit("VN"))\
#     .withColumn("version",F.lit(date_string + "_grab_crawler"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250710 修改融合测试，仅grab ploygon重新入库入库 ###############################
# df = spark.sql('''
# select * 
# from dev_map_poi.vn_grab_ods_0702 
# where get_json_object(content_str, '$.polygon') != '';
# ''')\
#    .withColumn("source",F.lit("grab_crawler"))\
#    .withColumn("region",F.lit("VN"))\
#    .withColumn("version",F.lit(date_string + "_grab_crawler"))\
#    .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250804 GoogleCrawler 存量入库 ###############################
# df = spark.sql('''
# select * 
# from dev_map_poi.vn_0814_google_old_date_need_process;
# ''')\
#     .withColumn("source",F.lit("google_crawler"))\
#     .withColumn("region",F.lit("VN"))\
#     .withColumn("version",F.lit(date_string + "_google_crawler"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250820 GoogleCrawler 增量入库 ###############################
# df = spark.sql('''
# select *
# from dev_map_poi.vn_0820_google_0715_version_need_process
# ''')\
#     .withColumn("source",F.lit("google_crawler"))\
#     .withColumn("region",F.lit("VN"))\
#     .withColumn("version",F.lit(date_string + "_google_crawler"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ############################### 250821 spx 增量入库 ###############################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=spx_driver_240228')\
#     .filter(F.col("grass_date") > '2024-02-28' )\
#     .filter(F.col("grass_date") <= '2025-05-31')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("VN"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# df.count()
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250822 user 增量入库 ###############################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=user_240126')\
#     .filter((F.col("grass_date") > '2024-02-18') & (F.col("grass_date") <= '2024-09-15'))\
#     .union(spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=user_240126')\
#         .filter('grass_date in ("20240301_20240630","20250521_20250531")'))\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("VN"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# print("增量：",df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250928 grab 存量数据入库 ###############################
# df = spark.sql("select * from dev_map_poi.vn_grab_ods_0925_with_polygon")\
#      .withColumn("version",F.lit(date_string + "_grab_crawler"))\
#      .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 251111 标准化from xiaoqing ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     select *,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id
#     where grass_date = '2025-10-27' and region = 'VN'
# ) t1
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN' and grass_date = '2025-11-08'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################# 251113 标准化from xiaoqing补 ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     select regexp_extract(ods_id, "_(.*)", 1) unique_id from dev_map_poi.tmp_vn_raw_to_fmt_bad_ods_id_4628                                                        
# ) t1
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = "VN" and grass_date = "2025-11-08"
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null;
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################# 251224 street fix ###################################
# SQL = '''
# select t2.*
# from (
#     select 
#         pp_id
#         ,regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id
#         ,debug_info.version version
#         ,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     WHERE region = 'VN' 
#     AND grass_date = '2025-12-07'
#     AND extra_info['completeness_type'] = '0'
#     AND extra_info['ner_result_json'] IS NOT NULL
#     AND UPPER(extra_info['ner_result_json']) LIKE '%"TYPE":"STREET"%'
# ) t1
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN'
#     and grass_date in ('2025-12-09')
    
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260116 入GrabQ4增量及更新数据799107 ############################################################
# SQL = """
# select * from dev_map_poi.vn_grab_ods_1230_with_polygon;
# """
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260116 入GoogleQ4增量及更新数据 ############################################################
# SQL = """
# select * from dev_map_poi.google_incre_vn_20251117_normal;
# """
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260127 补累积增量 ############################################################
# print(date_string)
# for i in range(3,100):
#     # 生成的字符串始终包含5位数字，并在不足5位时用0填充
#     p = '{:05d}'.format(i)
#     path = f'hdfs://R2/projects/map_poi/hdfs/dev/wei.hehw/vn_insert_data_260129/part-{p}-549480d7-7af2-423d-a45f-e92c58173042-c000.zstd.parquet'
#     print(path)
#     df = spark.read.parquet(path)\
#         .withColumn("version",F.lit(date_string))\
#         .select("content_str","region","source","version")
#     print("count: ", df.count())
#     send_df_to_kafka(df, batch_size, send_interval, topic)
# # ######################################## 260202 补漏入累积增量 ############################################################
# SQL = '''
# select t1.*
# from 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN' and grass_date='2026-01-24'
#     and source in ('user','spx_driver','google','foody_aggregate')
# ) t1 
# left join 
# (
#     select
#         regexp_extract(extra_info['ods_id'], '_(.*)', 1) as unique_id
#         ,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = 'VN' and grass_date = '2026-02-01'
#     --and grass_date = '2026-01-28'
# ) t2 
# on t1.unique_id = t2.unique_id and t1.source = t2.source
# where t2.unique_id is null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print(date_string)
# print("count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260206 累积增量hengmiao处理后 ############################################################
# path = f'hdfs://R2/projects/map_poi/hive/dev_map_poi/pipeline_ods_preprocess_vn/region=VN/grass_date=2026-02-00'
# df = spark.read.parquet(path)\
#                         .withColumn("source",F.col("source_name"))\
#                         .withColumn("region",F.lit("VN"))\
#                         .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# print(date_string)
# print("count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # # ######################################## 260209 补漏 ############################################################
# SQL = '''
# select t2.*
# from 
# (
#     select 
#         regexp_extract(extra_info['ods_id'], '_(.*)', 1) as unique_id
#         ,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = 'VN' and grass_date = '2026-02-08'
#     and debug_info.version in ('20260130-1027','20260129-1502') and common_info.source_name <> 'google'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'VN' and grass_date='2026-01-24'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print(date_string)
# print("count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ######################################## 260416 补std重启未成功入库数据 ############################################################
SQL = '''
select t1.*
from 
(
    select *
    from map_poi.map_pipeline_after_preprocess_df
    where region = 'VN' and grass_date='2026-04-13'
    and source in ('user','spx_driver','google','foody_aggregate')
) t1 
left join 
(
    select
        regexp_extract(extra_info['ods_id'], '_(.*)', 1) as unique_id
        ,common_info.source_name source
    from map_poi.app_pipeline_parse_map_poi__pp_layer_d
    where region = 'VN' and grass_date = '2026-04-15'
) t2 
on t1.unique_id = t2.unique_id and t1.source = t2.source
where t2.unique_id is null
'''
df = spark.sql(SQL)\
    .withColumn("version",F.lit(date_string))\
    .select("content_str","region","source","version")
print(date_string)
print("count: ", df.count())
send_df_to_kafka(df, batch_size, send_interval, topic)
