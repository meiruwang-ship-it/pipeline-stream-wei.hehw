'''
Author: wei.hehw
Date: 2026-05-11 14:51:29
LastEditors: wei.hehw
LastEditTime: 2026-05-11 14:53:11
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

parser = argparse.ArgumentParser()
parser.add_argument('--grass_date', type=str, required=True, help='instance excute date')
args = parser.parse_args()
YESTERDAY = args.grass_date
print(YESTERDAY)

GRASS_DATE = YESTERDAY
REGION='MY'
SOURCE = 'spx_driver_20240407'

def get_location_info(x: dict) -> dict:
    x['latitude'] = x['lm_driver_pin_lat']
    x['longitude'] = x['lm_driver_pin_lng']
    return deepcopy(x)

def get_raw_address(x: dict) -> dict:
#     full_raw_address = ((x['buyer_address'].strip() if x['buyer_address'] else '') + ',' 
#                         + (x['buyer_address_l1'].strip() if x['buyer_address_l1'] else '') + ','
#                         + (x['buyer_address_l2'].strip() if x['buyer_address_l2'] else '') + ',' 
#                         + (x['buyer_address_l3'].strip() if x['buyer_address_l3'] else '') + ','
#                         + (x['buyer_address_l4'].strip() if x['buyer_address_l4'] else '') + ','
#                         + REGION).lower()
    full_raw_address = (x['buyer_address'] if x['buyer_address'] else '') + ','\
        + (x['buyer_address_l1'] if x['buyer_address_l1'] else '') + ','\
        + (x['buyer_address_l2'] if x['buyer_address_l2'] else '') + ','\
        + (x['buyer_address_l3'] if x['buyer_address_l2'] else '') + ','\
        + (x['buyer_address_l4'] if x['buyer_address_l2'] else '') + ','\
        + REGION
    x['full_raw_address'] = full_raw_address
    x['hash_key'] = 'spx_' + hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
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

#################### 1.读ods数据 ################################
SQL = f'''
    select
        CASE WHEN lm_driver_pin_lng IS NOT NULL THEN CAST(lm_driver_pin_lng AS DOUBLE) ELSE '' END AS lm_driver_pin_lng,
        CASE WHEN lm_driver_pin_lat IS NOT NULL THEN CAST(lm_driver_pin_lat AS DOUBLE) ELSE '' END AS lm_driver_pin_lat,
        buyer_address_l1,
        buyer_address_l2,
        buyer_address_l3,
        buyer_address_l4,
        buyer_address_zipcode,
        buyer_address
    from spx_mart.dwd_spx_spsso_order_tracking_info_for_map_di_my 
    where grass_date > date_sub(cast("{GRASS_DATE}" as date), 31) 
    and grass_date <= "{GRASS_DATE}"
    and lm_driver_pin_lng is not null
    and lm_driver_pin_lat is not null
    and lm_driver_pin_lng != 0.0 
    and lm_driver_pin_lat != 0.0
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
df_rdd.take(1)

print("去重后数据量：", df_rdd.count())

################ 4.封装mq结构 ########################
df_rdd = spark.createDataFrame(df_rdd)
foodyDF = df_rdd.select(F.to_json(F.struct(df_rdd.columns)).alias("content_str"),
                    F.lit(SOURCE).alias('source'),
                    F.lit(REGION).alias("region"),
                    F.lit(GRASS_DATE).alias('grass_date'),
                    F.col('full_raw_address'))

################ 5.读历史数据 ########################
hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=MY/source=spx_driver_20240407"
his = spark.read.parquet(hisPath)
JSON = r'''{"buyer_address":"No 18 Jalan bungor 1/ks6 bandar botanic","buyer_address_l1":"Selangor","buyer_address_l2":"Bandar Botanic","buyer_address_l3":"Bandar Botanic","buyer_address_l4":"","buyer_address_zipcode":"41200","full_raw_address":"No 18 Jalan bungor 1/ks6 bandar botanic,Selangor,Bandar Botanic,Bandar Botanic,,MY","hash_key":"d0e4186a378f7948cff6bafbd3ff3cf9d65664e8c61d30090939e1de76f4d510","latitude":2.984032,"lm_driver_pin_lat":2.984032,"lm_driver_pin_lng":101.4319629,"longitude":101.4319629}'''
DF = spark.read.json(spark.sparkContext.parallelize([JSON]))
df_his = his.withColumn('result',F.from_json(F.col('content_str'),DF.schema)).select(F.col('result.*'))
#df_his.printSchema()

################ 6.过滤历史坐标不为空数据 ########################
df_his1 = df_his.filter('latitude!=0.0 and longitude!=0.0')
print("存量坐标不为空数据量：", df_his1.count())

df_his1 = df_his1.select('full_raw_address')\
    .withColumnRenamed('full_raw_address', 'full_raw_address_his')

################ 7.增量与历史求diff ########################
save_df = foodyDF.join(df_his1, (foodyDF.full_raw_address == df_his1.full_raw_address_his), 'left')\
    .filter('full_raw_address_his is null')\
    .select(foodyDF.columns)
print("处理后数据量：", save_df.count())

#################### 7.写入hdfs ##########################
save_df.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")