'''
Author: wei.hehw
Date: 2026-05-11 14:40:43
LastEditors: wei.hehw
LastEditTime: 2026-05-11 14:48:21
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

def parse_user_exit_info(x: dict) -> dict:
    '''parse user address table extinfo'''
    x['parsed_extinfo'] = None
    x['parsed_geoinfo'] = None
    x['parsed_geocache'] = None
    try:
        x['parsed_extinfo'] = json.loads(x.pop('_decoded_extinfo'))
        #x['parsed_geoinfo'] = json.loads(x['parsed_extinfo']['geoinfo'])
        x['parsed_geoinfo'] = x['parsed_extinfo']['geoinfo'] # 240626 update
        x['parsed_geocache'] = x['parsed_extinfo']['geocache']
    except:
        pass
    return deepcopy(x)

def get_location_info(x: dict) -> dict:
    latitude = None
    longitude = None
    geometry = None
    if x['parsed_geoinfo']:
        try:
            latitude = float(x['parsed_geoinfo']['region']['latitude'])
        except:
            pass
        try:
            longitude = float(x['parsed_geoinfo']['region']['longitude'])
        except:
            pass
        
    if not latitude and not longitude and x['parsed_geocache']:
        try:
            latitude = float(x['parsed_geocache']['latitude'])
            longitude = float(x['parsed_geocache']['longitude'])
        except:
            pass
    x['latitude'] = latitude
    x['longitude'] = longitude
    return deepcopy(x)
        
def get_admin_info(x: dict) ->  dict:
    x['admin_division_1'] = x['state']
    x['admin_division_2'] = x['city']
    x['admin_division_3'] = x['district']
    x['admin_division_4'] = x['town']
    return deepcopy(x)

def get_raw_address(x: dict) -> dict:
    x['raw_address'] = x['address']
#     full_raw_address = ((x['raw_address'].strip() if x['raw_address'] else '') + ',' 
#                         + (x['admin_division_1'].strip() if x['admin_division_1'] else '') + ','
#                         + (x['admin_division_2'].strip() if x['admin_division_2'] else '') + ',' 
#                         + (x['admin_division_3'].strip() if x['admin_division_3'] else '') + ','
#                         + (x['admin_division_4'].strip() if x['admin_division_4'] else '') + ','
#                         + REGION).lower()
    full_raw_address = x['raw_address'] + ',' + \
                      x['admin_division_1'] + ',' + \
                      x['admin_division_2'] + ',' + \
                      x['admin_division_3'] + ',' + \
                      x['admin_division_4'] + ',' + \
                      REGION
    x['full_raw_address'] = full_raw_address
    x['hash_key'] = 'user_' + hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
    return deepcopy(x)

def unify_ods_schema(x: dict) -> dict:
    res = {
        'id': x['id'],
        'unique_id': x['hash_key'],
        'userid': x['userid'],
        'address': x['address'],
        'state': x['state'],
        'city': x['city'],
        'district': x['district'],
        'town': x['town'],
        'zipcode': x['zipcode'],
        'latitude': x['latitude'],
        'longitude': x['longitude'],
        'full_raw_address': x['full_raw_address']
    }
    return res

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

# today = date.today()
# first_day_of_this_month = date(today.year, today.month, 1)
# LAST_DAY_OF_PREV_MONTH = first_day_of_this_month - timedelta(days=1)
# print(LAST_DAY_OF_PREV_MONTH)

parser = argparse.ArgumentParser()
parser.add_argument('--grass_date', type=str, required=True, help='instance excute date')
parser.add_argument('--region', type=str, required=True, help='region')
parser.add_argument('--source', type=str, required=True, help='BR')
args = parser.parse_args()
GRASS_DATE = args.grass_date
REGION = args.region
SOURCE = args.source
print(GRASS_DATE,REGION,SOURCE)


#################### 1.读ods数据 ################################
# ods_df = spark \
#     .sql(f'''
#     select *
#     from map_poi.ods_user_address_dim_tab_df
#     where grass_date='{GRASS_DATE}'
#     and region='{REGION}';
#     ''')
ods_df = spark \
    .sql(f'''
    select *
    from map_poi.ods_user_address_dim_tab_df_v3
    where grass_date='{GRASS_DATE}'
    and region='{REGION}';
    ''')
print("处理前数据量：", ods_df.count())

#################### 2.解析字段 ######################################
from pyspark import StorageLevel
user_insert_rdd = ods_df.rdd\
    .map(lambda x : x.asDict(recursive=True))\
    .map(parse_user_exit_info)\
    .map(get_location_info)\
    .map(get_admin_info)\
    .map(get_raw_address)\
    .map(unify_ods_schema)\
    .persist(StorageLevel.MEMORY_AND_DISK)

#################### 3.地址去重 ######################################
user_insert_rdd = user_insert_rdd\
    .map(lambda record: (record['full_raw_address'], record))\
    .reduceByKey(filter_duplicates)\
    .map(lambda x: x[1])\
    .persist(StorageLevel.MEMORY_AND_DISK)
print("去重后数据量:", user_insert_rdd.count())

################ 4.封装mq结构 ########################
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# 定义模式
schema = StructType([
    StructField("id", StringType(), nullable=True),
    StructField("unique_id", StringType(), nullable=True),
    StructField("userid", StringType(), nullable=True),
    StructField("address", StringType(), nullable=True),
    StructField("state", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("district", StringType(), nullable=True),
    StructField("town", StringType(), nullable=True),
    StructField("zipcode", StringType(), nullable=True),
    StructField("latitude", DoubleType(), nullable=True),
    StructField("longitude", DoubleType(), nullable=True),
    # StructField("user_verified", StringType(), nullable=True),
    # StructField("user_adjusted", StringType(), nullable=True),
    # StructField("geoinfo_confirm", StringType(), nullable=True),  
    # StructField("data_type", StringType(), nullable=True),
    # StructField("admin_division_1_filled", StringType(), nullable=True),
    # StructField("admin_division_2_filled", StringType(), nullable=True),  
    # StructField("admin_division_3_filled", StringType(), nullable=True),
    # StructField("admin_division_4_filled", StringType(), nullable=True),
    StructField("full_raw_address", StringType(), nullable=True),
    StructField("region", StringType(), nullable=True),   
    StructField("source", StringType(), nullable=True),
    StructField("grass_date", StringType(), nullable=True) 
])

# 将RDD转换为DataFrame，并指定模式
user_insert_rdd = spark.createDataFrame(user_insert_rdd, schema=schema)
#user_insert_rdd = spark.createDataFrame(user_insert_rdd)
userInsert = user_insert_rdd.select(F.to_json(F.struct(user_insert_rdd.columns)).alias("content_str"),
                    F.lit(SOURCE).alias('source'),
                    F.lit(REGION).alias("region"),
                    F.lit(GRASS_DATE).alias('grass_date'),
                    F.col('full_raw_address'))

################ 5.读历史数据 ########################
hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=BR/source=user"
his = spark.read.parquet(hisPath)\
    .select(F.col('full_raw_address').alias('full_raw_address_his'))

################ 6.增量与历史求diff ########################
save_df = userInsert.join(his, (userInsert.full_raw_address == his.full_raw_address_his), 'left')\
    .filter('full_raw_address_his is null')\
    .select(userInsert.columns)

print("处理后数据量:", save_df.count())

#################### 7.写入hdfs ##########################
save_df.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")

# #################### 5.修复分区 ##########################
# spark.sql('''msck repair table dev_map_poi.stream_pipeline_ods_tmp''')