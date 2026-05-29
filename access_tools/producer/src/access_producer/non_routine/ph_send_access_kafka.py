'''
Author: wei.hehw
Date: 2026-05-11 11:35:18
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:35:19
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


# ###################################### user ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=user')\
# .filter(F.col("grass_date") > '2023-08-20' )\
# .filter(F.col("grass_date") <= '2024-12-15')\
# .union(spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=user').filter('grass_date in ("20240301_20240630","20241007_20241215")'))\
# .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("PH"))\
#                         .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# 2025.03.05
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=user')\
# .filter(~F.col("grass_date").isin('20240301_20240630', '20241007_20241215'))\
# .filter(F.col("grass_date") > '2024-12-15' )\
# .filter(F.col("grass_date") <= '2025-02-21')\
# .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("PH"))\
#                         .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ###################################### google ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=google')\
#         .filter(F.col("grass_date") > '2023-08-20').filter(F.col("grass_date") <= '2024-12-22')\
# .union(spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=google').filter('grass_date = "20240817_20241222"'))\
# .withColumn("source",F.lit("google"))\
# .withColumn("region",F.lit("PH"))\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# 2025.03.05
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=google')\
# .filter(~F.col("grass_date").isin('20240817_20241222'))\
# .filter(F.col("grass_date") > '2024-12-22' )\
# .filter(F.col("grass_date") <= '2025-02-21')\
# .withColumn("source",F.lit("google"))\
# .withColumn("region",F.lit("PH"))\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

###################################### spx_driver ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=spx_driver/grass_date=2024-12-22')\
# .withColumn("source",F.lit("spx_driver"))\
# .withColumn("region",F.lit("PH"))\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# 2025.03.05
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=spx_driver/grass_date=2025-02-21')\
# .withColumn("source",F.lit("spx_driver"))\
# .withColumn("region",F.lit("PH"))\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

###################################### google_crawler #####################################################
# df = spark.sql('''
# select * from map_poi.map_pipeline_after_preprocess_df where region = 'PH' and grass_date = '2024-11-22' and source = 'google_crawler'
# ''')\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# 2025.03.05
# df = spark.sql('''
# select * from dev_map_poi.ph_google_crawler_ods_tmp_0305 
# where get_json_object(content_str,'$.full_address') is not null
# and get_json_object(content_str,'$.full_address') like '%Pilipinas'
# ''')\
# .withColumn("source",F.lit("google_crawler"))\
# .withColumn("region",F.lit("PH"))\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ##################################### 全量重刷 #####################################################
# ###################################### google #####################################################

# df = spark.sql('''
# select * from map_poi.map_pipeline_after_preprocess_df where region = 'PH' and grass_date = '2024-11-22' and source = 'google'
# ''')\
# .withColumn("version",F.lit(date_string+"google")).select("content_str","region","source","version")
# print ('google量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### google_crawler重刷 #####################################################

# df = spark.sql('''
# select t2.*
# from (
# select substring(ods_id,7,length(ods_id)) as unique_id
# from map_poi.dwd_pipeline_ods2pp_ph_relationship_daily
# where grass_date = '2025-01-15'
# ) t1 
# inner join (
# select *
# from map_poi.map_pipeline_after_preprocess_df
# where region='PH' and grass_date= '2024-11-22' and source='google_crawler') t2
# on t1.unique_id = t2.unique_id
# ''')\
# .withColumn("version",F.lit(date_string+"google_crawler")).selectExpr("content_str","region","source","version")
# df.persist(StorageLevel.MEMORY_AND_DISK)
# print ('google_crawler量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### here #####################################################

# df = spark.sql('''
# select * from map_poi.map_pipeline_after_preprocess_df where region = 'PH' and grass_date = '2024-11-22' and source = 'here'
# ''')\
# .withColumn("version",F.lit(date_string+"here")).select("content_str","region","source","version")
# print ('here量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ###################################### user #####################################################

# df = spark.sql('''
# select * from map_poi.map_pipeline_after_preprocess_df where region = 'PH' and grass_date = '2024-11-22' and source = 'user_tmp'
# ''')\
# .withColumn("version",F.lit(date_string+"user")).selectExpr("content_str","region","'user' as source","version")
# print ('user量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ###################################### spx_driver #####################################################

# df = spark.sql('''
# select * from map_poi.map_pipeline_after_preprocess_df where region = 'PH' and grass_date = '2024-11-22' and source = 'spx_driver'
# ''')\
# .withColumn("version",F.lit(date_string+"spx_driver")).selectExpr("content_str","region","source","version")
# print ('spx_driver量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ##################################### grab_crawler ######################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/ph-grab-preprocess-data')\
# .withColumn("source",F.lit("grab_crawler"))\
# .withColumn("region",F.lit("PH"))\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


##################################### grab_crawler 部分重刷-补poi-name ######################################################
# df = spark.sql('''
# select t2.*
# from 
# (select unique_id
# from dev_map_poi.tmp_ph_google_crawler_poi_0218
# where size(ods_categories) >= 1
# and ods_categories[0] not in ('Building','Intersection')
# and lower(ods_poi_name) not like '%street%') t1 
# inner join
# (select unique_id,content_str,region,source
# from map_poi.map_pipeline_after_preprocess_df
# where region = 'PH'
# and grass_date = '2024-11-22'
# and source = 'google_crawler') t2 
# on t1.unique_id = t2.unique_id
# ''').filter('unique_id != "ChIJ-3X-qDGh9zIRVY5qxc_eztk"')\
# .withColumn("version",F.lit(date_string)).select("content_str","region","source","version")
# df.persist(StorageLevel.MEMORY_AND_DISK)
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ################################ hengmiao空悬数据重新入库 ############################################3
# SQL = '''
# -- hengmiao提供的pp数据
# select t3.*
# from 
# (
#     select
#         region
#         ,grass_date
#         ,a.pp_id
#     from
#         (
#             select
#                 target_index_id
#                 ,pp_id
#                 ,split_index_id
#                 ,region
#                 ,grass_date
#             from dev_map_poi.dwd_same_pp_fmt_merge_di
#             where
#                 region = 'PH'
#                 and grass_date = '2025-02-23'
#         ) a
#         left join (
#             select
#                 index_id
#                 ,pp_id
#             from map_poi.dwd_pipeline_id_mapping_daily
#             where
#                 region = 'PH'
#                 and grass_date = '2025-03-04'
#         ) b on a.pp_id = b.pp_id
#         and a.target_index_id = b.index_id
#         left join (
#             select
#                 index_id
#                 ,pp_id
#             from map_poi.dwd_pipeline_id_mapping_daily
#             where
#                 region = 'PH'
#                 and grass_date = '2025-03-04'
#         ) c on a.pp_id = c.pp_id
#         and a.split_index_id = c.index_id
#     where
#         b.pp_id is null
#         and c.pp_id is null
# ) t1 
# inner join 
# (
#     select *, regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from map_poi.dwd_pipeline_id_mapping_daily
#     where region = 'PH'
#         and grass_date = '2025-03-04'
#         --and source <> 'data_mining'
#         and source = 'spx_driver'
# ) t2 
# on t1.pp_id = t2.pp_id
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df 
#     where region = 'PH' and ((grass_date = '2024-11-22' and source in('google_crawler','grab_crawler')) or (grass_date in ('2024-11-23', '2024-11-24')))
# ) t3
# on t2.unique_id = t3.unique_id
# '''
# df = spark.sql(SQL)\
# .select("content_str","region")\
# .withColumn("source",F.lit('spx_driver'))\
# .withColumn("version",F.lit(date_string)).selectExpr("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


################################ hengmiao空悬数据重新入库0310 8873############################################3
# SQL = '''
# -- hengmiao提供的pp数据
# select
#     t3.*
# from 
# (
#     select
#         region
#         ,grass_date
#         ,a.pp_id
#     from
#         (
#             select
#                 target_index_id
#                 ,pp_id
#                 ,split_index_id
#                 ,region
#                 ,grass_date
#             from dev_map_poi.dwd_same_pp_fmt_merge_di
#             where
#                 region = 'PH'
#                 and grass_date = '2025-03-06'
#         ) a
#         left join (
#             select
#                 index_id
#                 ,pp_id
#             from map_poi.dwd_pipeline_id_mapping_daily
#             where
#                 region = 'PH'
#                 and grass_date = '2025-03-10'
#         ) b on a.pp_id = b.pp_id
#         and a.target_index_id = b.index_id
#         left join (
#             select
#                 index_id
#                 ,pp_id
#             from map_poi.dwd_pipeline_id_mapping_daily
#             where
#                 region = 'PH'
#                 and grass_date = '2025-03-10'
#         ) c on a.pp_id = c.pp_id
#         and a.split_index_id = c.index_id
#     where
#         b.pp_id is null
#         and c.pp_id is null
# ) t1 
# inner join 
# (
#     select *, regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from map_poi.dwd_pipeline_id_mapping_daily
#     where region = 'PH'
#         and grass_date = '2025-03-10'
#         and source <> 'data_mining'
# ) t2 
# on t1.pp_id = t2.pp_id
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df 
#     where region = 'PH' and grass_date = '2025-03-05'
# ) t3
# on t2.unique_id = t3.unique_id;
# '''
# df = spark.sql(SQL)\
# .select("content_str","region", "source")\
# .withColumn("version",F.lit(date_string)).selectExpr("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ###################################### 全量重刷(包括截止0417增量) 257207801 #####################################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     and source = 'google'
#     and unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_google"))\
#     .select("content_str","region","source","version")
# print("google源开始发，量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     and source = 'spx_driver'
#     and unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_spx_driver"))\
#     .select("content_str","region","source","version")
# print("spx_driver源开始发，量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     and source = 'here'
#     and unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_here"))\
#     .select("content_str","region","source","version")
# print("here源开始发，量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     and source = 'google_crawler'
#     and unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_google_crawler"))\
#     .select("content_str","region","source","version")
# print("google_crawler源开始发，量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     and source = 'grab_crawler'
#     and unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_grab_crawler"))\
#     .select("content_str","region","source","version")
# print("grab_crawler源开始发，量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)




# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     and source = 'user'
#     and unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_user"))\
#     .select("content_str","region","source","version")
# print("user源开始发，量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250421 聚合es超时重发 ############################################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17'
#     and unique_id in (
#         select 
#             substr(extra_info['ods_id'], 7) as ods_id
#         from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#         where region = 'PH'
#         and grass_date = '2025-04-20'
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



# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17'
#     and source = 'user'
#     and unique_id = 'd3ce4c76a61ec4331eaf0f24020e308e31ab37a532a678ccadc26b95735d59ba';
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_user"))\
#     .select("content_str","region","source","version")
# print("user源开始发，量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

####################################### 250422重入pp未更新数据 #################################3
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
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = 'PH' and grass_date = '2025-04-20'
#     and debug_info.version not like '20250418%'
#     and common_info.source_name in ('google','google_crawler','user','here','grab_crawler','spx_driver')
# ) t1 
# left join 
# (
#     --本次入库全量
#     select unique_id, content_str
#     from map_poi.map_pipeline_after_preprocess_df 
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     --and unique_id is null
#     --and source = 'user'
#     --and unique_id = 'd3ce4c76a61ec4331eaf0f24020e308e31ab37a532a678ccadc26b95735d59ba'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string + "_refresh"))\
#     .select("content_str","region","source","version")
# print("refresh量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 250530 聚合es超时重发 ############################################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'PH' and grass_date = '2025-04-17_new'
#     and unique_id in (
#         select 
#             substr(extra_info['ods_id'], 7) as ods_id
#         from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#         where region = 'PH'
#         and grass_date = '2025-05-05'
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

# # ######################################## 250430 ph user重刷 ############################################################
# for i in range(0,10):
#     # 生成的字符串始终包含5位数字，并在不足5位时用0填充
#     P = '{:05d}'.format(i)
#     PATH = f'hdfs://R2/projects/map_poi/hive/map_poi/map_pipeline_after_preprocess_df/region=PH/grass_date=2025-04-17_new/source=user/part-{P}-365bc738-e78b-456e-b242-3a8122274966.c000.zstd.parquet'
#     df = spark.read.parquet(PATH)
#     print(PATH)
#     print("发送量级：", df.count())
#     print("版本号：", date_string + "_" + P)
    
#     df = df\
#     .withColumn("region",F.lit('PH'))\
#     .withColumn("source",F.lit('user'))\
#     .withColumn("version",F.lit(date_string + "_" + P))\
#     .select("content_str","region","source","version")
#     send_df_to_kafka(df, batch_size, send_interval, topic)



###################################### 250513增量入库(0417-0512) 2286193 #####################################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=user')\
#     .filter(~F.col("grass_date").isin('20240301_20240630', '20241007_20241215'))\
#     .filter(F.col("grass_date") > '2025-04-17' )\
#     .filter(F.col("grass_date") <= '2025-05-12')\
#     .withColumn("source",F.lit("user"))\
#                         .withColumn("region",F.lit("PH"))\
#                         .withColumn("version",F.lit(date_string + "_user")).select("content_str","region","source","version")
# print ('user量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=spx_driver')\
#     .filter(F.col("grass_date") > '2025-04-17' )\
#     .filter(F.col("grass_date") <= '2025-05-12')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("PH"))\
#     .withColumn("version",F.lit(date_string+"_spx_driver")).select("content_str","region","source","version")
# print ('spx_driver量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=google')\
#     .filter(~F.col("grass_date").isin('20240817_20241222'))\
#     .filter(F.col("grass_date") > '2025-04-17' )\
#     .filter(F.col("grass_date") <= '2025-05-12')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("PH"))\
#     .withColumn("version",F.lit(date_string+"_google")).select("content_str","region","source","version")
# print ('google量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

###################################### 250604增量入库 825211 #####################################################
# SQL = '''
# select
#     t1.content_str
#     ,t1.region
#     ,t1.source
# from 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = "PH" and grass_date = "2025-06-03"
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
#     where region = "PH" and grass_date = "2025-05-26"
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is null
# ;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

###################################### 250807增量入库 5514538 #####################################################
# SQL = """
# select * from dev_map_poi.ph_0807_google_old_date_need_process;
# """
# df = spark.sql(SQL)\
#      .withColumn("version", F.lit(date_string))\
#      .select("content_str", "region", "source", "version")
# print('量级:' + str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

###################################### 251014Google新增及更新数据 3138585 #####################################################
# SQL = """
# select * from dev_map_poi.google_incre_ph_251013_version;
# """
# df = spark.sql(SQL)\
#      .withColumn("version", F.lit(date_string))\
#      .select("content_str", "region", "source", "version")
# print('量级:' + str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.11.14 入PHWaze数据 5934585 ###################################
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
# "PH" as region
# from dev_map_poi.waze_ph_0908_1000w_result;
# """)
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 26.01.16 入PHWaze数据6211656  ###################################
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
#     )) as content_str,
#     "waze" as source,
#     "PH" as region
#     from dev_map_poi.waze_crawler_result_all 
#     where region = 'PH' and versions = 'ph_second_version';
# """)
# df = spark.sql(SQL)\
#           .withColumn("version", F.lit(date_string))\
#           .select("content_str", "region", "source", "version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # ######################################## 260122 入GoogleQ4增量及更新数据3985625 ############################################################
SQL = """
select * from dev_map_poi.google_incre_ph_260116_normal;
"""
df = spark.sql(SQL)\
          .withColumn("version", F.lit(date_string))\
          .select("content_str", "region", "source", "version")
cnt = df.count()
print("df count: " + str(cnt))
print("date_string: " + date_string)
send_df_to_kafka(df, batch_size, send_interval, topic)