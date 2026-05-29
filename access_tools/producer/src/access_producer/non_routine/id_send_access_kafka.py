'''
Author: wei.hehw
Date: 2026-05-11 11:26:46
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:26:48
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
    rdd.repartition(2).foreachPartition(lambda iterator: send_partition_to_kafka(iterator, batch_size, send_interval, topic))


# ####################################### user ######################################################
# ##（截止20231010的数据）
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=user/grass_date=1970-01-02_ad4_filled')\
#                        .withColumn("source",F.lit("user"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### here ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=here/grass_date=1970-01-02_ad4_filled')\
#                        .withColumn("source",F.lit("here"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)
# #
# ######################################## tomtom ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=tomtom/grass_date=1970-01-02_ad4_filled')\
#                        .withColumn("source",F.lit("tomtom"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### google ######################################################
# ##（截止20231011的数据）
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=google/grass_date=1970-01-02_ad4_filled_decolumn')\
#                        .withColumn("source",F.lit("google"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ###################################### parent_poi 1109 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=parent_poi/grass_date=1970-12-32')\
#                        .withColumn("source",F.lit("parent_poi"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### google_click 1205 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/map_pipeline_after_preprocess_df/region=ID/source=google_click_new_2/grass_date=2023-12-04')\
#                        .withColumn("source",F.lit("google"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### interpolation 1208 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/map_pipeline_after_preprocess_df/region=ID/source=interpolation/grass_date=2023-11-09_filtered')\
#                        .withColumn("source",F.lit("interpolation"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

###################################### google_click 1211 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/map_pipeline_after_preprocess_df/region=ID/source=google_clicked_with_name_2')\
#                        .withColumn("source",F.lit("google"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ##################################### google_crawler 1211 ######################################################
# df = spark.read.parquet('/projects/map_poi/hdfs/dev/junqi.ge/google_poi_for_send_20231211')\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### google增量 518724 ######################################################
# ##（20231012至20240123的数据）
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=google/grass_date=2023-10-12_to_2024-01-23_decolumn')\
#                        .withColumn("source",F.lit("google"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ####################################### user增量 38327961 ######################################################
# ##（20231011至20240123的数据）
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=user')\
#     .filter((F.col("grass_date") >= '2023-10-11') & (F.col("grass_date") <= '2024-01-23'))\
#     .filter(F.col("grass_date") != '2023-10-16_tmp')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ######################################## 2040304 tomtom 4770147 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=tomtom/grass_date=1970-01-02_ad4_filled')\
#                        .withColumn("source",F.lit("tomtom"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### 2040304 here 16271138 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=here/grass_date=1970-01-02_ad4_filled')\
#                        .withColumn("source",F.lit("here"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ###################################### 240311 parent_poi 3926137 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=parent_poi/grass_date=1970-12-32')\
#                        .withColumn("source",F.lit("parent_poi"))\
#                        .withColumn("region",F.lit("ID"))\
#                        .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### 240417 google 16951090 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = "ID"
#     and grass_date = "2024-03-15"
#     and source = 'google'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### 240417 google_crawler 51379088 ######################################################
# SQL = '''
#     select 
#         content_str,region,source
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = "ID"
#     and grass_date = "2024-03-15"
#     and source = 'google_crawler'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ######## 240712处理user表切换导致24.3之后坐标为空，量级：45417679，异常时间段为20240301-20240710 ############
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=user')\
#     .filter('grass_date = "20240301_20240710"')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)
 
# ######## 处理user20240123至20241126的增量数据，已排除20240301-20240710异常时间段 ############
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=user')\
#     .filter('grass_date > "2024-01-23" and grass_date <= "2024-11-26"')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ######## 处理google20240124至20241126的增量数据 ############
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=google')\
#     .filter('grass_date > "2024-01-23" and grass_date <= "2024-11-26"')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string))

# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### user增量 240698334 ######################################################
# from datetime import datetime, timedelta
# from py4j.java_gateway import java_import
# import os

# # 获取HDFS文件系统
# java_import(spark._sc._jvm, "org.apache.hadoop.fs.Path")
# java_import(spark._sc._jvm, "org.apache.hadoop.fs.FileSystem")
# java_import(spark._sc._jvm, "org.apache.hadoop.conf.Configuration")

# def check_hdfs_path_exists(path):
#     """
#     检查HDFS路径是否存在
#     """
#     try:
#         hadoop_conf = spark._sc._jsc.hadoopConfiguration()
#         fs = spark._sc._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
#         path_obj = spark._sc._jvm.org.apache.hadoop.fs.Path(path)
#         return fs.exists(path_obj)
#     except Exception as e:
#         print(f"检查路径时出错: {e}")
#         return False

# # 定义日期范围
# # start_date = datetime(2024, 11, 27)  # 2024-11-27
# start_date = datetime(2025, 2, 28)
# end_date = datetime(2025, 6, 22)     # 2025-06-18

# # 按日期循环发送
# current_date = start_date
# while current_date <= end_date:
#     date_str = current_date.strftime('%Y-%m-%d')
#     print(f"正在处理日期: {date_str}")
    
#     # 检查日期路径是否存在
#     hdfs_path = f'hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=user'
#     if not check_hdfs_path_exists(hdfs_path):
#         print(f'{date_str} HDFS路径不存在，跳过: {hdfs_path}')
#         current_date += timedelta(days=1)
#         continue
    
#     df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=user')\
#         .filter(~F.col("grass_date").isin('20240301_20240710'))\
#         .filter(F.col("grass_date") == date_str)\
#         .withColumn("source",F.lit("user"))\
#         .withColumn("region",F.lit("ID"))\
#         .withColumn("version",F.lit(date_string+"_user"))
    
#     df = df.select("content_str","region","source","version")
    
#     # 检查是否有数据
#     count = df.count()
#     print(f'{date_str} user量级：{count}')
    
#     if count > 0:
#         #writeToKafka(df)
#         send_df_to_kafka(df, batch_size, send_interval, topic)
#         print(f'{date_str} 数据发送完成')
#     else:
#         print(f'{date_str} 无数据，跳过')
    
#     # 移动到下一天
#     current_date += timedelta(days=1)
    
#     # 可选：添加延迟避免过快发送
#     import time
#     time.sleep(1)  # 延迟1秒

# print("user所有日期处理完成")

# # ####################################### foody增量 16628152 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=foody')\
#     .filter(F.col("grass_date") >= '2025-03-24' )\
#     .filter(F.col("grass_date") <= '2025-06-22')\
#     .withColumn("source",F.lit("foody"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string+"_foody"))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print ('foody量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)  

# # ####################################### spx增量 40051131 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=spx_driver')\
#     .filter(F.col("grass_date") >= '2025-03-24' )\
#     .filter(F.col("grass_date") <= '2025-06-22')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string+"_spx"))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print ('spx量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ####################################### google增量 1489257 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=google')\
#     .filter(F.col("grass_date") > '2024-11-26' )\
#     .filter(F.col("grass_date") <= '2025-06-22')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string+"_google"))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print ('google量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 增量 ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=user')\
#     .filter(~F.col("grass_date").isin('20240301_20240710'))\
#     .filter(F.col("grass_date") > '2025-06-22' )\
#     .filter(F.col("grass_date") <= '2025-06-25')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string+"_user"))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print ('user量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=foody')\
#     .filter(F.col("grass_date") > '2025-06-22' )\
#     .filter(F.col("grass_date") <= '2025-06-25')\
#     .withColumn("source",F.lit("foody"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string+"_foody"))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print ('foody量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)  

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=spx_driver')\
#     .filter(F.col("grass_date") > '2025-06-22' )\
#     .filter(F.col("grass_date") <= '2025-06-25')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string+"_spx"))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print ('spx量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=google')\
#     .filter(F.col("grass_date") > '2025-06-22' )\
#     .filter(F.col("grass_date") <= '2025-06-25')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("ID"))\
#     .withColumn("version",F.lit(date_string+"_google"))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print ('google量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 补T+1暂停期间缺的数据 ######################################################
# SQL = '''
# select
#     t1.content_str
#     ,t1.region
#     ,t1.source
# from 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = "ID" and grass_date = "2025-07-20"
# ) t1 
# left join 
# (
#     select
#         pp_id
#         ,extra_info["ods_id"] ods_id
#         ,regexp_extract(extra_info["ods_id"], "_(.*)", 1) unique_id
#         ,debug_info.version version
#         ,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = "ID" and grass_date = "2025-07-20"
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
# 	.select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 250813GoogleCrawler存量 ######################################################
# SQL = """
# select * from dev_map_poi.id_0807_google_old_date_need_process;
# """
# df = spark.sql(SQL)\
#     .withColumn("version", F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 250926Grab存量V1 ######################################################
# SQL = """
# select * from dev_map_poi.id_grab_ods_0925_with_polygon_1;
# """
# df = spark.sql(SQL)\
#     .withColumn("version", F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 250926Grab存量V2 ######################################################
# SQL = """
# select * from dev_map_poi.id_grab_ods_0925_with_polygon_2;
# """
# df = spark.sql(SQL)\
#     .withColumn("version", F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ####################################### 251030ID增量15409347 ######################################################
# SQL = """
# select * from dev_map_poi.google_incre_id_251030_version;
# """
# df = spark.sql(SQL)\
#     .withColumn("version", F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.11.13 入IDWaze数据2206329  ###################################
# SQL = (f"""
# select 
# distinct venueid,
# to_json(struct(
# name,
# cleanname,
# address,
# venueid,
# lat,
# lng)) as content_str,
# "waze" as source,
# "ID" as region
# from dev_map_poi.waze_id_0812_1000w_result;
# """)
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.11.13 入IDWaze数据2206329  ###################################
# SQL = (f"""
# select 
# distinct venueid,
# to_json(struct(
#     name,
#     cleanname,
#     address,
#     venueid,
#     lat,
#     lng
# )) as content_str,
# "waze" as source,
# "ID" as region
# from dev_map_poi.waze_crawler_result_all 
# where region = 'ID' and versions = 'id_second_version';
# """)
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260104 入GrabQ4增量及更新数据2572959 ############################################################
# SQL = """
# select * from dev_map_poi.id_grab_ods_1230_with_polygon;
# """
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# cnt = df.count()
# print("df count: " + str(cnt))
# print("date_string: " + date_string)
# send_df_to_kafka(df, batch_size, send_interval, topic)

####################################### 260304 hengmiao提供数据 ######################################################
# SQL = '''
# select t1.*
# from (
#     SELECT *
#     FROM map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'ID' AND grass_date = '2026-03-01'
# ) t1 
# left join dev_map_poi.tmp_id_poi_filter_origin_data_0226_1 t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
# 	.select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

####################################### 260305 hengmiao提供数据 ######################################################
# SQL = '''
# select t2.*
# from dev_map_poi.tmp_id_poi_filter_origin_data_0305_1 t1 
# left join (
#     select * from (select *,row_number() over(partition by unique_id order by 1) as rn
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'ID' and grass_date = '2026-03-02') t where rn=1 
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
# 	.select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ####################################### 260312 ID敏感数据 31 ######################################################
# SQL = '''
# select t2.*
# from (
#     select  
#         pp_id
#         ,extra_info['ods_id'] ods_id
#         ,regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id
#         ,debug_info.version version
#         ,common_info.source_name source
#     FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     WHERE region = 'ID' and grass_date = '2026-03-11'
#     and pp_id in (select pp_id from dev_map_poi.tmp_id_personal_to_process where pp_source not in ('data_mining','poi_platform','polygon_fill'))
# ) t1 
# left join 
# (
#     select * from (select *,row_number() over(partition by unique_id order by 1) as rn
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'ID' and grass_date = '2026-03-09') t where rn=1 
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
# 	.select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

####################################### 260312 ID敏感数据 31 ######################################################
# SQL = '''
# select t2.*
# from (
#     select  
#         pp_id
#         ,ods_id
#         ,regexp_extract(ods_id, '_(.*)', 1) unique_id
#         ,source
#     FROM map_poi.dwd_pipeline_id_mapping_daily
#     WHERE region = 'ID' and grass_date = '2026-03-12'
#     and pp_id in (select pp_id from dev_map_poi.tmp_id_personal_to_process where pp_source not in ('data_mining','poi_platform','polygon_fill'))
#     and ods_id is not null
# ) t1 
# left join 
# (
#     select * from (select *,row_number() over(partition by unique_id order by 1) as rn
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'ID' and grass_date = '2026-03-10') t where rn=1 
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
# 	.select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

####################################### 260318 街景入库 698139 ######################################################
SQL = '''
select * from dev_map_poi.tmp_vincent_streetview_online_version_202603013
'''
df = spark.sql(SQL)
df = df.withColumn('content_str',F.to_json(F.struct(df.columns)))\
    .withColumn("region",F.lit("ID"))\
    .withColumn("source",F.lit("stvw"))\
    .withColumn("version",F.lit(date_string))\
    .select("content_str","region","source","version")
print ('量级：'+str(df.count()))
send_df_to_kafka(df, batch_size, send_interval, topic)