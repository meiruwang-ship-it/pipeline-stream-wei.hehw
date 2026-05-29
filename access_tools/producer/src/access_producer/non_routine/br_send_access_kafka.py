'''
Author: wei.hehw
Date: 2026-05-11 11:28:02
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:28:03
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




# SQL = '''
#     select *,to_json(struct(*)) as content_str
# from map_poi.pp_layer_new_add
# where region = 'BR' and grass_date = '2024-09-01' and source = 'UL';
# '''
# region = 'BR'
# source = 'ul_fill_coordinates'
# print('version:',date_string)
# df =  spark.sql(sql)\
#     .withColumn("version",F.lit(date_string))
# df.count()

# df = spark.sql(SQL)\
#     .select('content_str')\
#     .withColumn('region',F.lit(region))\
#     .withColumn('source',F.lit(source))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# send_df_to_kafka(df, batch_size, send_interval, topic)



# ### vn foody .... 筛选重发,解决多中括号的问题
# sql = """
# select t1.region, t1.source, t1.content_str
# from map_poi.map_pipeline_after_preprocess_df t1
# join map_poi.dwd_pipeline_id_mapping_daily t2
# on t1.unique_id = substring(t2.ods_id,7,length(t2.ods_id))
# where t2.region = 'VN'
# and t2.grass_date = '2024-09-19'
# and t2.source IN ('foody', 'foody_aggregate', 'spx_driver', 'ul_fill_coordinates')
# and (t2.raw_address like '[%[%' and  t2.raw_address like '%]%]%')
# and t1.region = 'VN'
# and t1.grass_date = '2024-07-16'
# """

# # sql = """
# # select t1.region, t1.source, t1.content_str
# # from map_poi.map_pipeline_after_preprocess_df t1
# # join map_poi.dwd_pipeline_id_mapping_daily t2
# # on t1.unique_id = substring(t2.ods_id,7,length(t2.ods_id))
# # where t2.region = 'VN'
# # and t2.grass_date = '2024-08-04'
# # and t2.source = 'spx_driver'
# # and (t2.raw_address like '[%[%' and  t2.raw_address like '%]%]%')
# # and t1.region = 'VN'
# # and t1.grass_date = '2024-07-16'
# # """

# df = spark.sql(sql)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# cnt = df.count()
# print("df count " + str(cnt))

# # df = df.limit(2)
# # df.show(5, False, True)

# send_df_to_kafka(df, batch_size, send_interval, topic)

# ############################# 25.03.14重刷 ###################################
# df = spark.sql('select content_str,source,region from dev_map_poi.br_zipcode_update_tmp_250302;')\
#     .select("content_str","region","source")\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df2 = spark.sql('select content_str,source,region from dev_map_poi.br_ad2_distance_update_250314_tmp;')\
#     .select("content_str","region","source")\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ############################# 25.03.14入增量 23929956 ###################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=google')\
#     .filter('grass_date > "2024-06-27" and grass_date <= "2024-07-29"')\
#     .union(spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=google').filter('grass_date="20240730_20250131"'))\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("BR"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ############################# 25.03.14入增量 24854424 ###################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=spx_driver')\
#     .filter('grass_date > "2024-06-26" and grass_date <= "2025-01-31"')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("BR"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.03.14入增量 28018979 ###################################
# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=user')\
#     .filter('grass_date > "2024-06-22" and grass_date <= "2025-01-31"')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("BR"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.06.03入抓取增量 ###################################
# SQL = '''
# select *
# from dev_map_poi.br_0603_2000w
# '''


# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("google_crawler增量量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.06.16入抓取增量 ###################################
# SQL = '''
# select *
# from dev_map_poi.google_from_waze_0616_432w_2
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("google_crawler增量量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.07.03入增量 ###################################
# SQL = '''
# select *
# from dev_map_poi.tmp_br_incre_2400w_0703
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("google_crawler增量量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=google')\
#     .filter('grass_date in("2025-03-13","20250201_20250312","20250314_20250701")')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("BR"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print("google增量量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=user')\
#     .filter('grass_date > "2025-01-31" and grass_date <= "2025-06-30"')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("BR"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print("user增量量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=spx_driver')\
#     .filter('grass_date > "2025-01-31" and grass_date <= "2025-06-30"')\
#     .withColumn("source",F.lit("spx_driver"))\
#     .withColumn("region",F.lit("BR"))\
#     .withColumn("version",F.lit(date_string))
# df = df.select("content_str","region","source","version")
# #writeToKafka(df)
# print("spx_driver增量量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ############################# 25.07.10补数据 ###################################
# SQL = '''
# select
#     t1.*
# from 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = "BR" and grass_date = "2025-06-30"
# ) t1 
# left join 
# (
#     -- 5091133
#     select
#         pp_id
#         --,extra_info["ods_id"] ods_id
#         ,regexp_extract(extra_info["ods_id"], "_(.*)", 1) unique_id
#         ,debug_info.version version
#         ,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = "BR" and grass_date = "2025-07-06"
#     and common_info.source_name in ("user","spx_driver","google","google_crawler")
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is null
# ;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.07.11入xiaoqiang数据 ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     -- 35089862
#     select ods_id,regexp_extract(ods_id, "_(.*)", 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id
#     where grass_date = "2025-07-07"
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "BR" 
#     AND grass_date = "2025-06-30"
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# ;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("from_xq_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.07.14入xiaoqiang数据 44975448 ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     -- 44975448
#     select ods_id,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id
#     where grass_date in ('2025-07-13') and region = 'BR'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date in ('2025-06-30')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("from_xq_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ############################# 25.07.14补0711漏的581844 ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     select ods_id,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.br_google_crawler_tmp_0714
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date in ('2025-06-30')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("from_xq_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.07.16入xiaoqiang数据 3637219 ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     -- 44975448
#     select ods_id,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id
#     where grass_date = '2025-07-14' and region = 'BR'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date in ('2025-06-30')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("from_xq_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################# 25.07.17入waze数据 12017019 ###################################
# SQL = '''
# select to_json(struct(
#         name,
#         cleanname,
#         address,
#         venueid,
#         lat,
#         lng
#     )) as content_str,
#     "BR" region,
#     "waze" as source
# from dev_map_poi.br_waze_0605_all
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("waze_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


# ############################# 25.07.23入zhiming数据:PP 表通过Ad2轮廓筛选，要过滤掉的pp_id 1057256###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     select * from dev_map_poi.pp_out_ad2_res_df_250721
#     where source in ('user', 'spx_driver')
# ) t0
# left join 
# (
#     select *,regexp_extract(ods_id, '_(.*)', 1) unique_id 
#     from map_poi.dwd_pipeline_id_mapping_daily 
#     where  region = 'BR' and grass_date = '2025-07-21'
# ) t1
# on t0.pp_id = t1.pp_id
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date in ('2025-06-30')
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null

# union all 

# select *
# from map_poi.map_pipeline_after_preprocess_df
# WHERE region = 'BR' 
# AND grass_date in ('2025-06-30')
# and unique_id = 'user_bb844640055f427b938492642121e5de9efdd4224a6aac8f2ca29449e6d116fe'
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################# 25.07.25入抓取增量 ###################################
# SQL = '''
# select * 
# from dev_map_poi.tmp_br_incre_1000w_0725;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("google_crawler增量量级：", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################# 25.07.29 入xiaoqiang数据 2489538 ###################################
# SQL = '''
# select
#    t2.*
# from 
# (
#     -- 2489538
#     select ods_id,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id 
#     where grass_date = '2025-07-27' and region = 'BR'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date in ('2025-07-27') and source = 'google_crawler'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("from_xq_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################ 25.07.30 入br增量 ###################################
# SQL = '''
# select
#     t1.*
# from (
#     select * from map_poi.map_pipeline_after_preprocess_df
#     where region = 'BR' and grass_date = '2025-07-28'
# ) t1 
# left join 
# (
#     select * from map_poi.map_pipeline_after_preprocess_df
#     where region = 'BR' and grass_date = '2025-06-30'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("量级: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.07.31 入xiaoqiang数据 11900 ###################################
# SQL = '''
# select
#    t2.*
# from 
# (
#     -- 11900
#     select ods_id,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id 
#     where grass_date = '2025-07-30' and region = 'BR'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date in ('2025-07-27') and source = 'google_crawler'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("from_xq_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)
############################# 25.07.31 入waze_fill_zipcode数据 11900 ###################################
# SQL = '''
# select to_json(struct(
# name,
# cleanname,
# address,
# venueid,
# lat,
# lng)) as content_str,
# "BR" as region,
# "waze" as source
# from dev_map_poi.br_waze_0605_all;
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("waze_fill_zipcode_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################ 25.07.31 入xiaoqiang数据 11900 ###################################
# SQL = '''
# select
#    t2.*
# from 
# (
#     -- 11900
#     select ods_id,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id 
#     where grass_date = '2025-07-30' and region = 'BR'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date in ('2025-07-27') and source = 'google_crawler'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print("from_xq_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.09.04 重入waze数据解决State of和federal问题 ###################################
# SQL = '''
# select to_json(struct(
# name,
# cleanname,
# address,
# venueid,
# lat,
# lng)) as content_str,
# "BR" as region,
# "waze" as source
# from dev_map_poi.br_waze_0605_all;
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("waze_fill_zipcode_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################# 25.09.17 fmt 长度 大于150重刷 ###################################
# SQL = '''
# select t3.*
# from
# (
#     select 
#         pp_id
#         ,regexp_extract(extra_info['ods_id'], '_(.*)', 1) unique_id
#         ,common_info.source_name source
#         ,debug_info.version version
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where grass_date = '2025-09-16'
#     and region = 'BR'
#     and length(address_info.formatted_address['pt']) > 150
#     and common_info.source_name in ('google', 'google_crawler')
# ) t2 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     and grass_date = '2025-09-15'
# ) t3 
# on t2.unique_id = t3.unique_id
# where t3.unique_id is not null;
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.09.24 waze标准化from xiaoqing ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     -- 9139722
#     select *,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id
#     where grass_date = '2025-09-01' and region = 'BR'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date = '2025-09-22'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.09.28 BR Q2 GoogleCrawler增量 ###################################
# SQL = '''
# select * from dev_map_poi.google_incre_br_0513version;
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.10.13 waze标准化from xiaoqing ###################################
# SQL = '''
# select
#     t2.*
# from 
# (
#     -- 247492
#     select *,regexp_extract(ods_id, '_(.*)', 1) unique_id
#     from dev_map_poi.dwd_raw_to_fmt_ods_id
#     where grass_date='2025-09-28_poi_opt' and region = 'BR'
# ) t1 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' 
#     AND grass_date = '2025-10-11'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)
############################# 25.11.27 入BRGoogle新增数据及更新数据13928121 ###################################
# SQL = '''
# select *
# from dev_map_poi.google_incre_br_251127_version;
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")
# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################# 25.12.08 入BRWaze新增数据 ###################################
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
#   "BR" AS region,
#   "waze" AS source
# FROM (
#   SELECT t1.*
#   FROM (
#     SELECT * 
#     FROM dev_map_poi.waze_br_1107_1000w_result
#     WHERE address LIKE '%Brasil%' OR address LIKE '%Brazil%'
#   ) t1
#   LEFT ANTI JOIN (
#     SELECT substr(ods_id, 7) AS ods_id 
#     FROM map_poi.dwd_pipeline_id_mapping_daily
#     WHERE region = "BR"
#       AND grass_date = "2025-12-07"
#       AND source = 'waze'
#   ) t2 ON t1.venueid = t2.ods_id
# ) t3;
# '''
# df = spark.sql(SQL)\
#           .withColumn("version",F.lit(date_string))\
#           .select("content_str","region","source","version")

# print("_count: ", df.count())
# send_df_to_kafka(df, batch_size, send_interval, topic)

# # # ######################################## 260305 入修改坐标数据 ############################################################
# print(date_string)
# for i in range(0,20):
#     # 生成的字符串始终包含5位数字，并在不足5位时用0填充
#     p = '{:05d}'.format(i)
#     path = f'hdfs://R2/projects/map_poi/hive/dev_map_poi/wei.hehw/tmp_br_need_update_zipcode_ods/part-{p}-e8642965-b190-4e06-8760-285f65a79bd1-c000.zstd.parquet'
#     print(path)
#     df = spark.read.parquet(path)\
#         .withColumn("version",F.lit(date_string))\
#         .select("content_str","region","source","version")
#     print("count: ", df.count())
#     send_df_to_kafka(df, batch_size, send_interval, topic)


## ###################过滤260308中zipcode不正确的数据重发 #########################

# sql = """
# select 
#     content_str,
#     source,
#     region
# from map_poi.map_pipeline_after_preprocess_df
# where region = 'BR'
# and grass_date = '2026-03-06'
# and unique_id in (
#     select substr(ods_id, 7) as unique_id
#     from map_poi.dwd_pipeline_id_mapping_daily
#     where region = 'BR'
#     and grass_date = '2026-03-08'
#     and index_id in (
#         select index_id from dev_map_poi.br_need_update_index_id_260308
#     )
# )
# """

## ###################过滤260308中 查询es 异常的pp数据重发 #########################

# sql = """
# select 
#     content_str,
#     source,
#     region
# from map_poi.map_pipeline_after_preprocess_df
# where region = 'BR'
# and grass_date = '2026-03-06'
# and unique_id in (
#     select 
#         substr(extra_info['ods_id'], 7) as ods_id
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = 'BR'
#     and grass_date = '2026-03-08'
#     and array_contains(map_keys(extra_info), 'aggregate_failed')
# )
# """


#### ##################### 重刷260309 部分zipcode不正确的数据） ############################################################
# sql = """
# select 
#     content_str,
#     source,
#     region
# from map_poi.map_pipeline_after_preprocess_df
# where region = 'BR'
# and grass_date = '2026-03-07'
# and unique_id in (
#     select substr(ods_id, 7) as unique_id
#     from map_poi.dwd_pipeline_id_mapping_daily
#     where region = 'BR'
#     and grass_date = '2026-03-11'
#     and index_id in (
#         select index_id from dev_map_poi.br_need_update_index_id_260309
#     )
# )
# """


# df = spark.sql(sql).withColumn("version", F.lit(date_string)).select("content_str", "region", "source", "version")
# print(f"_count: {df.count()}")
# df.show(1, False, True)
# send_df_to_kafka(df, batch_size, send_interval, topic)

#### ##################### 重刷260315 部分zipcode不正确的数据， BR zipcode发生了更新） ############################################################
sql = """
select 
    content_str,
    source,
    region
from map_poi.map_pipeline_after_preprocess_df
where region = 'BR'
and grass_date = '2026-03-11'
and unique_id in (
    select substr(ods_id, 7) as unique_id
    from map_poi.dwd_pipeline_id_mapping_daily
    where region = 'BR'
    and grass_date = '2026-03-15'
    and index_id in (
        select index_id from dev_map_poi.br_need_update_index_id_260315
    )
)
"""


df = spark.sql(sql).withColumn("version", F.lit(date_string)).select("content_str", "region", "source", "version")
print(f"_count: {df.count()}")
df.show(1, False, True)
send_df_to_kafka(df, batch_size, send_interval, topic)

# #### ##################### 20260313 补缺失 ############################################################
# SQL = '''
# select 
#     t1.*
# FROM (
#     SELECT *
#     FROM map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'BR' AND grass_date = '2026-03-07'
#     AND source IN ('user', 'google', 'spx_driver', 'foody','foody_aggregate')
# ) t1
# LEFT JOIN (
#     SELECT
#         region,
#         pp_id,
#         element_at(extra_info, 'ods_id') AS ods_id,
#         REGEXP_EXTRACT(element_at(extra_info, 'ods_id'), '_(.*)', 1) AS unique_id,
#         debug_info.version AS version,
#         common_info.source_name AS source
#     FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     WHERE region = 'BR' and grass_date = '2026-03-12'
# ) t2 
# ON t1.region = t2.region
# AND t1.unique_id = t2.unique_id
# AND t1.source = t2.source
# where t2.unique_id is null
# '''
# df = spark.sql(SQL).withColumn("version", F.lit(date_string)).select("content_str", "region", "source", "version")
# print(f"_count: {df.count()}")
# send_df_to_kafka(df, batch_size, send_interval, topic)
