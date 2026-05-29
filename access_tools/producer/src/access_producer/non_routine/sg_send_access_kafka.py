'''
Author: wei.hehw
Date: 2026-05-11 11:35:42
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:35:44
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

############################### 建库 #####################################
# df = spark.sql("select * from dev_map_poi.google_cralwer_result_all  where region = 'SG' and get_json_object(content_str,'$.full_address') like '%Singapore%'")
# JSON = r'''{"id":"ChIJ-2W3LPDIzTERHdLJ_-8YqYo","admins":["43000","Selangor","Malaysia"],"full_address":"Jalan BBLS 1, 43000, Selangor, Malaysia","poi_name":"Jalan BBLS 1","address":"43000, Selangor, Malaysia","lat":2.902942,"lon":101.7633666,"page":1,"query":"Jalan bbls 1","url":"https://www.google.com/maps/search/Jalan%20bbls%201/@1.2076757344293216,103.95226616644558,16z?hl=en&entry=ttu","center_lat":"1.2076757344293216","center_lon":"103.95226616644558","detail":"[\"200005294_1414910526\", \"Jalan bbls 1\", 1.2076757344293216, 103.95226616644558]","index_id":"200005294_1414910526","all_info":"[null, null, null, null, null, null, null, null, \"1Iq8Z8n_J4rf1e8PyKqv2Qs\", \"0ahUKEwjJuY3rytyLAxWKb_UHHUjVK7sQmBkIFSgB\", null, null, null, null, [\"1Iq8Z8n_J4rf1e8PyKqv2Qs\", \"0ahUKEwjJuY3rytyLAxWKb_UHHUjVK7sQ8BcIFigA\", [\"43000\", \"Selangor\", \"Malaysia\"], null, null, null, null, null, null, [null, null, 2.902942, 101.7633666], \"0x31cdc8f02cb765fb:0x8aa918efffc9d21d\", \"Jalan BBLS 1\", null, null, null, null, null, 1, \"Jalan BBLS 1, 43000, Selangor, Malaysia\", null, null, null, null, null, null, [null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, [[[1], \"Favourites\", null, 1, null, null, null, null, null, null, null, \"0ahUKEwjJuY3rytyLAxWKb_UHHUjVK7sQwaQDCCMoAA\"], [[2], \"Want to go\", null, 1, null, null, null, null, null, null, null, \"0ahUKEwjJuY3rytyLAxWKb_UHHUjVK7sQwaQDCCQoAQ\"], [[7], \"Travel plans\", null, 1, null, null, null, null, null, null, null, \"0ahUKEwjJuY3rytyLAxWKb_UHHUjVK7sQwaQDCCUoAg\"], [[4], \"Starred places\", null, 1, null, null, null, null, null, null, null, \"0ahUKEwjJuY3rytyLAxWKb_UHHUjVK7sQwaQDCCYoAw\"]], null, null, null, \"0ahUKEwjJuY3rytyLAxWKb_UHHUjVK7sQ0JcGCCIoCw\"], null, null, null, null, \"Asia/Kuala_Lumpur\", null, null, null, null, null, null, [null, null, null, \"1Iq8Z8n_J4rf1e8PyKqv2Qs\"], null, \"43000, Selangor, Malaysia\", null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, 0, null, null, null, null, null, null, null, null, null, null, \"ChIJ-2W3LPDIzTERHdLJ_-8YqYo\", 1, null, null, null, null, null, null, null, null, [null, \"SearchResult.TYPE_TRANSPORTATION\", [\"SearchResult.TYPE_TRANSPORTATION\", \"MY\", 80, 84, 85, 151], \"Jalan BBLS 1\", [null, null, 188, 187, 1166, 186]], \"/g/11tt1_b9my\", null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, \"ms\", null, \"English\", \"en\", null, null, null, null, null, null, null, null, null, null, null, null, null, null, [1], null, 0, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, [0], null, null, null, null, null, null, [], null, null, null, null, null, null, null, null, null, null, null, null, \"Selangor, Malaysia\", null, null, null, null, null, null, null, [\"https://www.google.com/search?q=local+guide+program&ibp=gwp;0,26,OiUKIyIfSmFsYW4gQkJMUyAxIFNlbGFuZ29yLCBNYWxheXNpYSgC&pcl=lp\"], null, null, null, null, null, null, null, null, [[[7, [[\"Jalan BBLS 1\"], [\"43000\"], [\"Selangor\"], [\"Malaysia\"]]], [2, [[\"Jalan BBLS 1, 43000, Selangor, Malaysia\"]]], [1, [[\"43000, Selangor, Malaysia\"]]], [4, [[\"Selangor, Malaysia\"]]]], [null, null, null, null, \"43000\", \"Selangor\", \"MY\"]], null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, \"CgxKYWxhbiBiYmxzIDGSAQVyb3V0ZeABAA\", null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, [[\"0x31cdc8f02cb765fb:0x8aa918efffc9d21d\", null, null, \"/g/11tt1_b9my\", \"ChIJ-2W3LPDIzTERHdLJ_-8YqYo\"]], null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, \"MY\", null, [[[[\"3588726478193597701\", \"4735918140338553457\"], 0.84, [[\"Dengkil\"]]], [[\"6697235661544321825\", \"5788384421854036150\"], 0.75, [[\"Eurasia\"]]], [[\"3838864218157506081\", \"1926661682396279329\"], 0.75, [[\"Far East\"]]], [[\"3588324121660546747\", \"7567139019505785181\"], 0.75, [[\"Kuala Lumpur Metropolitan Area\"]]], [[\"3588327207814776297\", \"-6319325473736152148\"], 0.75, [[\"Klang Valley\"]]], [[\"3473633859703615663\", \"523990490436148440\"], 0.5, [[\"Malaysia\"]]], [[\"3588315926516925535\", \"2801730317337885625\"], 0.81, [[\"Selangor\"]]], [[\"3245111407805806961\", \"9097027281001183143\"], 0.75, [[\"East Indies\"]]], [[\"3617427754144894165\", \"2929326679793671057\"], 0.75, [[\"South East Asia\"]]], [[\"3588727656063206135\", \"-7290284246724815701\"], 0.83, [[\"Sepang\"]]]]]]]"}''';
# DF = spark.read.json(scontext.parallelize([JSON]))
# df = df.withColumn('result', F.from_json(F.col('content_str'),DF.schema)).select(F.col('result.*'))\
#     .filter('id is not null')\
#     .withColumnRenamed("id", "hash_key")
# df = df.select(F.to_json(F.struct(df.columns)).alias("content_str"))

# df = df.withColumn("source",F.lit("google_crawler"))\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string + "_google_crawler"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.sql("select * from dev_map_poi.sg_grab_ods_0527")\
#     .withColumn("source",F.lit("grab_crawler"))\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string + "_grab_crawler"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=SG/source=google')\
#     .withColumn("source",F.lit("google"))\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string + "_google"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# -- 实际未入库数据：104117
# SQL = '''
# select
#     t1.*
# from 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'SG' and grass_date = '2025-05-28'
# ) t1 
# left join 
# (
#     -- 5091133
#     select
#         pp_id
#         ,extra_info["ods_id"] ods_id
#         ,regexp_extract(extra_info["ods_id"], "_(.*)", 1) unique_id
#         ,debug_info.version version
#         ,common_info.source_name source
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where region = "SG" and grass_date = "2025-05-29"
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is null
# ;
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string + "_add"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=SG/source=user')\
#     .withColumn("source",F.lit("user"))\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string + "_user"))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################### 250912 zipcode=-/000000重入 #####################################
# SQL = '''
# select t3.*
# from 
# (
#     select 
#         index_id
#         ,element_at(admin_info.zipcode, 1) zipcode
#         ,common_info.source_name source_name
#         ,extra_info['master_address_pp_id'] master_address_pp_id
#         ,extra_info['master_pp_source'] master_pp_source
#         ,extra_info['master_address_pp_source'] master_address_pp_source
#     from map_poi.app_pipeline_to_search_daily
#     where grass_date="2025-06-05" and region="SG"
#     and admin_info.zipcode[0] in ("-","000000")
# ) t1 
# left join 
# (
#     select 
#         pp_id
#         ,regexp_extract(extra_info["ods_id"], "_(.*)", 1) unique_id
#         ,common_info.source_name source
#         ,debug_info.version version
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where grass_date="2025-06-05" and region="SG"
# ) t2 
# on t1.master_address_pp_id = t2.pp_id
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG" 
#     AND grass_date = "2025-06-05"
#     --and unique_id in ('user_25843e9813d37ec21ed7f06b3b95bc733a7d923146fbbdc4bc50eb7bb646d45d','user_cac29ebec8d61c02d5f06de24713f0c19f1dea047c70bdf165fd21f4235535ba')
# ) t3 
# on t2.unique_id = t3.unique_id
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250915 zipcode=-/000000重入 #####################################
# SQL = '''
# select t3.*
# from 
# (
#     select 
#         index_id
#         ,element_at(admin_info.zipcode, 1) zipcode
#         ,common_info.source_name source_name
#         ,extra_info['master_address_pp_id'] master_address_pp_id
#         ,extra_info['master_pp_source'] master_pp_source
#         ,extra_info['master_address_pp_source'] master_address_pp_source
#     from map_poi.app_pipeline_to_search_daily
#     where grass_date="2025-09-14" and region="SG"
#     and admin_info.zipcode[0] in ("-","000000")
# ) t1 
# left join 
# (
#     select 
#         pp_id
#         ,regexp_extract(extra_info["ods_id"], "_(.*)", 1) unique_id
#         ,common_info.source_name source
#         ,debug_info.version version
#     from map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     where grass_date="2025-09-14" and region="SG"
# ) t2 
# on t1.master_address_pp_id = t2.pp_id
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG" 
#     AND grass_date = "2025-06-05"
#     --and unique_id in ('user_25843e9813d37ec21ed7f06b3b95bc733a7d923146fbbdc4bc50eb7bb646d45d','user_cac29ebec8d61c02d5f06de24713f0c19f1dea047c70bdf165fd21f4235535ba')
# ) t3 
# on t2.unique_id = t3.unique_id
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250916 zipcode=-/000000重入 #####################################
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
#     where grass_date in ("2025-09-15") and region="SG"
#     and admin_info.zipcode[0] in ("-","000000")
# ) t2 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG"
#     AND grass_date = "2025-06-05"
# ) t3 
# on t2.unique_id = t3.unique_id
# where t3.unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 250918 全量重刷 #####################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG"
#     AND grass_date = "2025-06-05"
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)
############################### 250919 未更新数据重刷 #####################################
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
#     where grass_date='2025-09-18' and region='SG'
#     and debug_info.version <> '20250918-1722'
# ) t2 
# left join 
# (
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'SG' 
#     AND grass_date = '2025-06-05'
#     and source in ('user','google','google_crawler','grab_crawler')
# ) t3 
# on t2.unique_id = t3.unique_id
# where t3.unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################### 260115 全量重刷 #####################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG"
#     AND grass_date = "2025-06-05"
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

############################### 260116 未更新数据重刷 #####################################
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
#     where region = 'SG' and grass_date = '2026-01-15'
#     and debug_info.version not in ('20260115-1445','20260115-1508')
# ) t1 
# left join 
# (
    
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'SG' and grass_date = '2025-06-05'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null;
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


############################### 260116 pfmt逗号结尾数据重刷 #####################################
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
#     FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     WHERE region = 'SG' 
#     AND grass_date = '2026-01-15'
#     AND address_info.partial_formatted_address['en'] IS NOT NULL
#     AND address_info.partial_formatted_address['en'] <> ''
#     AND address_info.partial_formatted_address['en'] LIKE '%,'
# ) t1 
# left join 
# (
    
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     where region = 'SG' and grass_date = '2025-06-05'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null;
# '''

# # sg zipcode 地址数据
# topic = "map_poi.access_high_priority_test"
# SQL = f'''
# select 
#     to_json(struct(zipcode, blk_no, street, building, address, latitude, longitude, True as is_need_distribute)) as content_str
#     , 'SG' as region,"sg_official_zipcode" as source
# from dev_map_poi.sg_parse_zipcode_list
# limit 5
# '''


# ##############SG official zipcode address ################
# SQL = f'''
# select 
#     to_json(struct(zipcode, blk_no, street, building, address, latitude, longitude)) as content_str
#     , 'SG' as region,"sg_official_zipcode" as source
# from dev_map_poi.sg_parse_zipcode_list
# '''

# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# df.show(1, False, True)
# send_df_to_kafka(df, batch_size, send_interval, topic)

# print("sg official zipcodde adress done")


# # ############################### 260209 全量重刷 #####################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG"
#     AND grass_date = "2025-06-05"
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ############################### 260209 全量重刷 #####################################
SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG"
#     AND grass_date = "2025-06-05"
#     and source = 'user'
#     limit 10
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# ############################### 260421 全量重刷 #####################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG"
#     AND grass_date = "2025-06-05"
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# # ############################### 260423 重刷未更新数据 #####################################
# SQL = '''
# select t2.*
# from (
#     select  
#         pp_id
#         ,REGEXP_EXTRACT(element_at(extra_info, 'ods_id'), '_(.*)', 1) AS unique_id
#         ,common_info.source_name source
#         ,debug_info.version version
#     FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     WHERE region = 'SG' and grass_date = '2026-04-22'
#     and common_info.source_name not in ('sg_official_zipcode','poi_platform')
#     and debug_info.version not in ('20260421-1811','20260421-1757','20260422-1610','20260422-1723','20260422-1735','20260423-0927','20260423-0956')
# ) t1 
# left join 
# (
#     SELECT *
#     FROM map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'SG' AND grass_date = '2025-06-05'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)



# ############################### 260423 全量重刷 #####################################
# SQL = '''
#     select *
#     from map_poi.map_pipeline_after_preprocess_df
#     WHERE region = "SG"
#     AND grass_date = "2025-06-05"
#     AND unique_id = "ChIJ5eQKLpIZ2jERSLSlJY63xYE"
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)


# SQL = '''
# select t2.*
# from (
#     select  
#         pp_id
#         ,REGEXP_EXTRACT(element_at(extra_info, 'ods_id'), '_(.*)', 1) AS unique_id
#         ,common_info.source_name source
#         ,debug_info.version version
#     FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
#     WHERE region = 'SG' and grass_date = '2026-04-21'
#     and pp_id in ('58SGK2vDREUrL4akXe','4bSGeR6oKOu7Y0lmD8','9eSGzM1l7RFX3KKO3n','b3SGqXMNZOiR3OGxBw','79SGGN0bX7FpaPx7kO','3eSG3xP2Xc5zrDND5','fcSGdkvZn0sGoxePod','06SGo1d4aaTER0deMO','caSG3ZpPkDu5zgbGB2','64SGPML9XqIoDmj5z5','70SGPMm56WtoDzD3d8')
# ) t1 
# left join 
# (
#     SELECT *
#     FROM map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'SG' AND grass_date = '2025-06-05'
# ) t2 
# on t1.unique_id = t2.unique_id
# where t2.unique_id is not null
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

# SQL = '''
#     SELECT *
#     FROM map_poi.map_pipeline_after_preprocess_df
#     WHERE region = 'SG' AND grass_date = '2025-06-05'
#     and unique_id = 'ChIJ5eQKLpIZ2jERSLSlJY63xYE'
# '''
# df = spark.sql(SQL)\
#     .withColumn("region",F.lit("SG"))\
#     .withColumn("version",F.lit(date_string))\
#     .select("content_str","region","source","version")
# print ('量级：'+str(df.count()))
# send_df_to_kafka(df, batch_size, send_interval, topic)

SQL = '''
select t2.*
from (
    select  
        pp_id
        ,REGEXP_EXTRACT(element_at(extra_info, 'ods_id'), '_(.*)', 1) AS unique_id
        ,common_info.source_name source
        ,debug_info.version version
    FROM map_poi.app_pipeline_parse_map_poi__pp_layer_d
    WHERE region = 'SG' and grass_date = '2026-04-23'
    and pp_id in ('74SGP4b80WSo1PLlvM',
'd9SG532d72Tvx19l4R',
'f8SG9431lktLMlkNDj',
'cbSGnrZdXdSjlWbklM',
'79SGxKZ0oWsY5XpPaL',
'61SGwamkaGFYKw6wNj',
'9cSG9JO49xHL5nlGvo',
'03SG6k0R85U0m8g91G',
'a1SGZNLO3aUoWbJ2Z0',
'96SGlZxdmGhOnlnb7k',
'79SGGN0bX7FpaPx7kO',
'aeSGzOYgr2iX3K5w4m',
'4bSGeR6oKOu7Y0lmD8',
'aaSGNpvl4gUD6ko5ME',
'0aSGMo6Gk5U3gqe3xP',
'09SGlglEgRTOnZoJWg',
'58SGK2vDREUrL4akXe',
'a9SGkMnXgPtzmw7agb',
'3eSG3xP2Xc5zrDND5',
'a5SGjmDJpNh8jBmqnz',
'b0SGXG5a4afRd9B275',
'73SG2zbBL2SEN36B90',
'06SGo1d4aaTER0deMO',
'fcSGdkvZn0sGoxePod',
'd5SGMG55WYc3gkZ4Mw',
'8dSGkYKnbbczedWPwd',
'64SGPML9XqIoDmj5z5',
'6dSGwMgNgYiYKjlxk8',
'6bSGdomJ8dFGovP7qr',
'9bSGwYqO5esYKj7dEN',
'9eSGzM1l7RFX3KKO3n',
'70SGPMm56WtoDzD3d8',
'fbSG0z5npGt1qzOxzj',
'eeSGaoG4PEiXqgJGmZ',
'0bSGlod046FO8B1rLn',
'8fSG5Llz39SvEXgJj4',
'd9SGP5bbK3To1P9W8N',
'ceSGJjJGN1tljPaOpg',
'b3SGqXMNZOiR3OGxBw',
'5eSG9po42zhLMlLlGN',
'4cSGk1MXejIzmME3BE',
'73SG24dY3DfEM44RL9',
'75SGKkYWZlurX1pBB1',
'46SGd63nBZIGoxjBXa',
'e5SGva1NpRsROBBMBP')
) t1 
left join 
(
    SELECT *
    FROM map_poi.map_pipeline_after_preprocess_df
    WHERE region = 'SG' AND grass_date = '2025-06-05'
) t2 
on t1.unique_id = t2.unique_id
where t2.unique_id is not null
'''
df = spark.sql(SQL)\
    .withColumn("region",F.lit("SG"))\
    .withColumn("version",F.lit(date_string))\
    .select("content_str","region","source","version")
print ('量级：'+str(df.count()))
send_df_to_kafka(df, batch_size, send_interval, topic)

