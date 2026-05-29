'''
Author: wei.hehw
Date: 2026-05-11 11:36:15
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:36:17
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
# ######################################## 0828 user_unsaved ############################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=user_unsaved/grass_date=2023-08-21')\
#                        .withColumn("source",F.lit("user_unsaved"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ######################################## 0828 interpolation ####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=interpolation/grass_date=2023-08-21')\
#                        .withColumn("source",F.lit("interpolation"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ######################################## 0828 foody ############################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=foody_aggregate/grass_date=2023-08-21')\
#                        .withColumn("source",F.lit("foody_aggregate"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=foody_no_aggregate/grass_date=2023-08-21')\
#                        .withColumn("source",F.lit("foody_no_aggregate"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ######################################## 240410 google_crawler 14961395 ############################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = "TH"
#     and grass_date = "2024-04-10"
#     and source = "google_crawler";
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250411 google增量 ############################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=google_final_230410')\
#     .filter('grass_date > "2023-04-09" and grass_date <= "2025-04-10"')\
#                        .withColumn("source",F.lit("google"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string + "_google"))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250411 全量重刷 ############################################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df 
#     where region = 'TH' and grass_date = '2024-04-10'
#     and source not in ('google_crawler', 'interpolation', 'user_unsaved')
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_fully"))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=foody_aggregate/grass_date=2023-05-08')\
#                        .withColumn("source",F.lit("foody_aggregate"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string + "_fully"))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=foody_no_aggregate/grass_date=2023-05-08')\
#                        .withColumn("source",F.lit("foody_no_aggregate"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string + "_fully"))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250413 google_crawler增量 ############################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=google_crawler/grass_date=2025-04-13_2')\
#                        .withColumn("source",F.lit("google_crawler"))\
#                        .withColumn("region",F.lit("TH"))\
#                        .withColumn("version",F.lit(date_string + "_fully"))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # # ######################################## 250414 聚合es超时重发 ############################################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'TH' and grass_date = '2025-04-14'
#     and unique_id in (
#         select 
#             substr(extra_info['ods_id'], 7) as ods_id
#         from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#         where region = 'TH'
#         and grass_date = '2025-04-13'
#         and array_contains(map_keys(extra_info), 'aggregate_failed')
# )
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_agg"))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250414 聚合es超时重发 ############################################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'TH' and grass_date = '2025-04-14'
#     and source = 'interpolation'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_interpolation"))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250415 零件未更新重发 ############################################################
# SQL = '''
# -- 260381 (本次全量重刷后，有26w数据pp库未更新但本次发过数据)
# select
#     t2.*
# from 
# (
#     -- 不是本次入库的数据 4599441
#     select
#         pp_id
#         ,extra_info['ods_id'] ods_id
#         ,regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id
#         ,debug_info.version version
#         ,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = 'TH' and grass_date = '2025-04-14'
#     and debug_info.version not like '202504%'
#     and common_info.source_name in ('google','google_crawler','user','spx_driver','foody_aggregate','foody_no_aggregate','here','interpolation')
# ) t1 
# left join 
# (
#     --本次入库全量
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where grass_date = '2025-04-14' and region = 'TH'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_refresh"))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# SQL = '''
# select *
# from map_poi.map_pipeline_after_preprocess_df 
# where region = 'TH' and grass_date = '2025-04-14'
# and source = 'google_crawler'
# and unique_id = 'ChIJleFaqalrz4URT2QRw7y7_zY'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_test"))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# # ######################################## 250422 ############################################################
# SQL = '''
#     select t1.*
#     from 
#     (
                
#         select *
#         from map_poi.map_pipeline_after_preprocess_df 
#         where region = 'TH' and grass_date = '2025-04-14'
#         and source = 'google_crawler'
#     ) t1 
#     left join 
#     (
#         select
#             pp_id
#             ,extra_info['ods_id'] ods_id
#             ,regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id
#             ,debug_info.version version
#             ,common_info.source_name source
#         from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#         where grass_date='2025-04-18' and region = 'TH'
#         and common_info.source_name in ('google','google_crawler','user','spx_driver','foody_aggregate','foody_no_aggregate','here','interpolation')
#     ) t2 
#     on t1.unique_id = t2.unique_id
#     where t2.unique_id is null
# ;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)



# # ######################################## 250424重入 ############################################################
# SQL = '''
# select *
# from map_poi.map_pipeline_after_preprocess_df
# where region = 'TH' and grass_date in ('2025-04-14')
# and source in('here','google_crawler')
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_refresh"))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250425 address_std入库 ############################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=hot_fix/grass_date=2025-04-25_update')\
#     .withColumn("source",F.lit("hot_fix"))\
#     .withColumn("region",F.lit("TH"))\
#     .withColumn("version",F.lit(date_string))
# print("df count: " + str(df.count()))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # # ######################################## 250805 Google差值入库 ############################################################
# SQL = """
# select *
# from
# dev_map_poi.th_0805_google_old_date_need_process;
# """
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "google_crawler"))
# print("df count: " + str(df.count()))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # # ######################################## 250901 增量 ############################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=google')\
#     .filter('grass_date > "2025-04-10" and grass_date <= "2025-08-30"')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("TH"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("df count: " + str(df.count()))
# print("date_string: " + str(date_string))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=foody_aggregate')\
#     .filter(F.col("grass_date") >= '2025-03-24' )\
#     .filter(F.col("grass_date") <= '2025-08-30')\
#     .withColumn("source",F.lit("foody_aggregate"))\
#     .withColumn("region",F.lit("TH"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("df count: " + str(df.count()))
# print("date_string: " + str(date_string))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=spx_driver')\
#     .filter(F.col("grass_date") > '20230301')\
#     .filter(F.col("grass_date") <= '20250721')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("TH"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("df count: " + str(df.count()))
# print("date_string: " + str(date_string))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=user')\
#     .filter('grass_date > "2023-03-31" and grass_date <= "2025-08-30"')\
#     .union(spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=user')\
#         .filter('grass_date in ("20250518_20250816")'))\
#         .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("TH"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("df count: " + str(df.count()))
# print("date_string: " + str(date_string))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # # ######################################## 250915 问题数据重入 ############################################################
# SQL = '''
# select t3.*
# from
# (
#     select 
#         pp_id
#         ,regexp_extract(extra_info["ods_id"], "_(.*)", 1) unique_id
#         ,common_info.source_name source
#         ,debug_info.version version
                     
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where grass_date="2025-09-14" and region="TH"
#     and ELEMENT_AT(extra_info, "aggregate_failed") is not null
# ) t2 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE grass_date="2025-09-13" and region="TH"
# ) t3 
# on t2.unique_id = t3.unique_id
# where t3.unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# # # ######################################## 250922 zipcode重入 ############################################################
# SQL = '''
# select t2.*
# from (
#     select *,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.tmp_for_zipcode_std
#     where source not in ('address_std','parentwithchild','poi_platform','admin_filled','')
#     and source is not null
# ) t1
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'TH'
#     and grass_date in ('2025-09-18')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250923 zipcode重入 ############################################################
# now = datetime.datetime.now()
# date_string = now.strftime("%Y%m%d-%H%M")
# SQL = '''
# select t2.*
# from (
#     select *,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.tmp_for_zipcode_std_twice
#     where source not in ('address_std','parentwithchild','poi_platform','admin_filled','')
#     and source is not null
# ) t1
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'TH'
#     and grass_date in ('2025-09-21')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250924 es超时数据重入 ############################################################
# SQL = '''
# select t2.*
# from (
#     select 
#         pp_id,regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id,debug_info.version version,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = 'TH'
#     and grass_date = '2025-09-22'
#     --and contains(map_keys(extra_info), 'aggregate_failed')
#     and ELEMENT_AT(extra_info,'aggregate_failed') is not null
# ) t1
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'TH'
#     and grass_date in ('2025-09-21')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250924 zipcode重入 4983000 ############################################################
# SQL = '''
# select t2.*
# from (
#     select *,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.tmp_for_zipcode_std_and_replace_final_0924
#     where source not in ('address_std','parentwithchild','poi_platform','admin_filled','')
#     and source is not null
# ) t1
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'TH'
#     and grass_date in ('2025-09-21')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250925 THGrab源接入  ############################################################
# SQL = '''
# select * from dev_map_poi.th_grab_ods_0918_with_polygon;
# '''
# df = spark.sql(SQL)\
#      .withColumn("version",F.lit(date_string))\
#      .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250926 THGrab源存量入库  ############################################################
# SQL = '''
# select * from dev_map_poi.th_grab_ods_0925_with_polygon;
# '''
# df = spark.sql(SQL)\
#      .withColumn("version",F.lit(date_string))\
#      .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 251013 THGoogleCrawler源存量入库  ############################################################
# SQL = '''
# select * from dev_map_poi.google_incre_th_251013_version;
# '''
# df = spark.sql(SQL)\
#      .withColumn("version",F.lit(date_string))\
#      .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 251114 user ad3继承重刷 ############################################################
# SQL = '''
# select t1.*
# from 
# (
#     select
#         *
#     from map_poi.map_pipeline_after_preprocess_df 
#     where region = 'TH' and grass_date = '2025-11-11'
#     and source in ('user')
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df 
#     where region = 'TH' and grass_date = '2025-04-14'
#     and source = 'user'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 251117 重刷es超时 ############################################################
# SQL = '''
# select t2.*
# from 
# (
#     select 
#         pp_id
#         ,extra_info['ods_id'] ods_id
#         ,regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id
#         ,debug_info.version version
#         ,common_info.source_name source
#         ,ELEMENT_AT(extra_info,'filtered') as filtered
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = 'TH'
#     and grass_date = '2025-11-16'
#     and ELEMENT_AT(extra_info,'aggregate_failed') is not null
# ) t1 
# left join 
# (
#     select
#         *
#     from map_poi.map_pipeline_after_preprocess_df 
#     where region = 'TH' and grass_date = '2025-11-11'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 251208 入库waze数据 ############################################################
# SQL = '''
# select to_json(struct(
# name,
# cleanname,
# address,
# venueid,
# lat,
# lng)) as content_str,
# "TH" as region,
# "waze" as source
# from dev_map_poi.waze_th_1015_1000w_result
# where address like '%ประเทศไทย%';
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 251229 入GoogleQ4增量及更新数据4474521 ############################################################
# SQL = """
# select * from dev_map_poi.google_incre_th_20251201_normal;
# """
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260104 入GrabQ4增量及更新数据1327152 ############################################################
# SQL = """
# select * from dev_map_poi.th_grab_ods_1230_with_polygon;
# """
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 26.01.22 入THWaze数据1694896  ###################################
SQL = (f"""
select 
distinct venueid,
to_json(struct(
    name,
    cleanname,
    address,
    venueid,
    lat,
    lng
    )) as content_str,
    "waze" as source,
    "TH" as region
    from dev_map_poi.waze_crawler_result_all 
    where region = 'TH' and versions = 'th_second_version';
""")
df = spark.sql(SQL)\
          .withColumn("version", F.lit(date_string))\
          .select("content_str", "region", "source", "version")
print("量级: ", df.count())
send_df_to_kafka(df, batch_size, send_interval, topic)