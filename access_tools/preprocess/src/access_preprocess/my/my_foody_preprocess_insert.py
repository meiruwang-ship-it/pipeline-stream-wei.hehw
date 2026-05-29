'''
Author: wei.hehw
Date: 2026-05-11 14:48:57
LastEditors: wei.hehw
LastEditTime: 2026-05-11 14:48:59
Description: 请填写简介
'''
import json
from copy import deepcopy
import pyspark.sql.types as T
import pyspark.sql.functions as F
from datetime import date,datetime,timedelta
from pyspark.sql import SparkSession
from pyspark import SparkConf,SparkContext
import argparse
global YESTERDAY
import re
import hashlib

conf = SparkConf() \
    .setAppName("MyApp1") \
    .set('spark.yarn.dist.archives', 'hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/gjq_py36.tar.gz#environment') \
    .set('spark.pyspark.python', './environment/bin/python') \
    .set('spark.yarn.queue', 'map-dev') \
    .set('spark.executor.cores', '2') \
    .set('spark.executor.memory', "10g") \
    .set('spark.dynamicAllocation.enabled', 'true') \
    .set("spark.dynamicAllocation.initialExecutors", '250') \
    .set("spark.dynamicAllocation.minExecutors", '1') \
    .set("spark.dynamicAllocation.maxExecutors", '300')\
    .set("spark.default.parallelism","3600") \

spark = SparkSession \
                .builder \
                .config(conf=conf) \
                .enableHiveSupport() \
                .getOrCreate()
sc = spark.sparkContext

def get_location_info(x: dict) -> dict:
    x['latitude'] = x['complete_latitude']
    x['longitude'] = x['complete_longitude']
    return deepcopy(x)

def get_raw_address(x: dict) -> dict:
#     full_raw_address = ((x['delivery_address'].strip() if x['delivery_address'] else '') + ',' 
#                         + (x['delivery_state'].strip() if x['delivery_state'] else '') + ','
#                         + (x['delivery_city'].strip() if x['delivery_city'] else '') + ',' 
#                         + (x['delivery_district'].strip() if x['delivery_district'] else '') + ','
#                         + REGION).lower()
    full_raw_address = x['delivery_address'] + ','+\
                    x['delivery_state'] + ','+\
                    x['delivery_city'] + ','+\
                    x['delivery_district'] + ','+\
                    REGION
    x['full_raw_address'] = full_raw_address
    x['hash_key'] = 'foody_' + hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
    return deepcopy(x)

def filter_duplicates(record1, record2):
    '''根据address/street + ad1 + ad2 + ad3 + ad4 + A/O + ph 去重，优先保留坐标不为空'''
    latitude1 = record1['latitude']
    longitude1 = record1['longitude']
    latitude2 = record2['latitude']
    longitude2 = record2['longitude']
    
    # 优先保留经纬度不为空的行
    if latitude1 is not None and longitude1 is not None:
        return record1
    if latitude2 is not None and longitude2 is not None:
        return record2
    
    return record1

parser = argparse.ArgumentParser()
parser.add_argument('--grass_date', type=str, required=True, help='instance excute date')
args = parser.parse_args()
YESTERDAY = args.grass_date
print(YESTERDAY)

GRASS_DATE = YESTERDAY
REGION='MY'
SOURCE = 'foody'

#################### 1.读ods数据 ################################
SQL = f'''
    select
        complete_latitude
        ,complete_longitude
        ,delivery_address
        ,delivery_state
        ,delivery_city
        ,delivery_district
        ,delivery_latitude
        ,delivery_longitude
    from shopeefood.shopeefood_mart_adm_application_my_map_assignment_deliver_delivery_da 
    where dt = '{GRASS_DATE}'
    and delivery_address is not null
'''
df = spark.sql(SQL)
# print("处理前数据量：", df.count())

#################### 2.解析字段 ######################################
from pyspark import StorageLevel
df_rdd = df.rdd\
    .map(lambda x : x.asDict(recursive=True))\
    .map(get_location_info)\
    .map(get_raw_address)\
    .persist(StorageLevel.MEMORY_AND_DISK)
df_rdd.take(1)

#################### 3.地址去重 ######################################
df_rdd = df_rdd\
    .map(lambda record: (record['full_raw_address'], record))\
    .reduceByKey(filter_duplicates)\
    .map(lambda x: x[1])\
    .persist(StorageLevel.MEMORY_AND_DISK)
print("去重后数据量：", df_rdd.count())

################ 4.封装mq结构 ########################
df_rdd = spark.createDataFrame(df_rdd)
foodyDF = df_rdd.select(F.to_json(F.struct(df_rdd.columns)).alias("content_str"),
                    F.lit(SOURCE).alias('source'),
                    F.lit(REGION).alias("region"),
                    F.lit(GRASS_DATE).alias('grass_date'),
                    F.col('full_raw_address'))

################ 5.读历史数据 ########################
hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=foody"
his = spark.read.parquet(hisPath)\
    .select(F.col('full_raw_address').alias('full_raw_address_his'))

################ 6.增量与历史求diff ########################
save_df = foodyDF.join(his, (foodyDF.full_raw_address == his.full_raw_address_his), 'left')\
    .filter('full_raw_address_his is null')\
    .select(foodyDF.columns)
print("去重后数据量：", save_df.count())

#################### 7.写入hdfs ##########################
save_df.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")