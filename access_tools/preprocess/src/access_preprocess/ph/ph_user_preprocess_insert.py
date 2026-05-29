'''
Author: wei.hehw
Date: 2026-05-11 11:51:20
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:51:22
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

# today = date.today()
# first_day_of_this_month = date(today.year, today.month, 1)
# LAST_DAY_OF_PREV_MONTH = first_day_of_this_month - timedelta(days=1)
# print(LAST_DAY_OF_PREV_MONTH)

# GRASS_DATE = LAST_DAY_OF_PREV_MONTH
parser = argparse.ArgumentParser()
parser.add_argument('--grass_date', type=str, required=True, help='instance excute date')
args = parser.parse_args()
YESTERDAY = args.grass_date
print(YESTERDAY)

GRASS_DATE = YESTERDAY
REGION='PH'
SOURCE_NEW = 'user'
LABEL = 'DAILY_UPDATE'

def parse_user_exit_info(x: dict) -> dict:
    '''parse user address table extinfo'''
    x['parsed_extinfo'] = None
    x['parsed_geoinfo'] = None
    x['parsed_geocache'] = None
    try:
        x['parsed_extinfo'] = json.loads(x.pop('_decoded_extinfo'))
        #x['parsed_geoinfo'] = json.loads(x['parsed_extinfo']['geoinfo'])
        x['parsed_geoinfo'] = x['parsed_extinfo']['geoinfo'] # 240712 update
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
    full_raw_address = ((x['raw_address'].strip() if x['raw_address'] else '') + ',' 
                        + (x['admin_division_1'].strip() if x['admin_division_1'] else '') + ','
                        + (x['admin_division_2'].strip() if x['admin_division_2'] else '') + ',' 
                        + (x['admin_division_3'].strip() if x['admin_division_3'] else '') + ','
                        + (x['admin_division_4'].strip() if x['admin_division_4'] else '') + ','
                        + REGION).lower()
    x['full_raw_address'] = full_raw_address
    x['hash_key'] = hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
    return deepcopy(x)

def unify_ods_schema(x: dict) -> dict:
    res = {
        'zipcode': x['zipcode'],
        'admin_division_1': x['admin_division_1'],
        'admin_division_2': x['admin_division_2'],
        'admin_division_3': x['admin_division_3'],
        'admin_division_4': x['admin_division_4'],
        'latitude': x['latitude'],
        'longitude': x['longitude'],
        'raw_address': x['raw_address'],
        'userid': x['userid'],
        'id': x['id'],
        'full_raw_address': x['full_raw_address'],
        'hash_key': x['hash_key']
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

def get_extra_info(x: dict) -> dict:
    x['extra_info'] = {
        'zipcode': [x['zipcode']],
        'admin_division_1': [x['admin_division_1']],
        'admin_division_2': [x['admin_division_2']],
        'admin_division_3': [x['admin_division_3']],
        'admin_division_4': [x['admin_division_4']],
        'latitude': [x['latitude']],
        'longitude': [x['longitude']],
        'raw_address': [x['raw_address']],
        'userid': [x['userid']],        
        'id': [x['id']],
        'full_raw_address': [x['full_raw_address']],
        'hash_key': [x['hash_key']]
    }
    return deepcopy(x)

def unify_information_schema(x: dict) -> dict:
    res = {
        'information_id': x['hash_key'],
        'is_deleted': None,
        'place_type': None,
        'is_entity': None,
        'poi_info': None,
        'address_info': None,
        'admin_info': None,
        'location_info': None,
        'extra_info': x['extra_info'],
        'ctime': None,
        'mtime': None,
        'source': SOURCE_NEW,
        'region': REGION,
        'algorithm_version': None,
        'label': LABEL
    }
    return res

INFORMATION_SCHEMA = T.StructType([
    T.StructField('information_id', T.StringType(), False),
    T.StructField('is_deleted', T.BooleanType(), True),
    T.StructField('place_type', T.IntegerType(), True),
    T.StructField('is_entity', T.BooleanType(), True),
    T.StructField('poi_info', T.StructType([
        T.StructField('name_info', T.StructType([
            T.StructField('name', T.MapType(T.StringType(), T.StructType([
                T.StructField('lang_code', T.StringType(), True),
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ])), True),
            T.StructField('alias_name', T.ArrayType(T.StructType([
                T.StructField('lang_code', T.StringType(), True),
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ])), True)
        ]), True),
        T.StructField('category', T.StructType([
            T.StructField('value', T.StringType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ]), True),
    ]), True),
    T.StructField('address_info', T.StructType([
        T.StructField('formatted_address', T.MapType(T.StringType(), T.StructType([
            T.StructField('lang_code', T.StringType(), True),
            T.StructField('value', T.StringType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ])), True),
        T.StructField('alias_formatted_address', T.ArrayType(T.StructType([
            T.StructField('lang_code', T.StringType(), True),
            T.StructField('value', T.StringType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ])), True),
        T.StructField('partial_formatted_address', T.MapType(T.StringType(), T.StructType([
            T.StructField('lang_code', T.StringType(), True),
            T.StructField('value', T.StringType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ])), True),
        T.StructField('raw_address', T.ArrayType(T.StructType([
            T.StructField('lang_code', T.StringType(), True),
            T.StructField('value', T.StringType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ])), True),
        T.StructField('address_component', T.StructType([
            T.StructField('area_info', T.MapType(T.StringType(),T.MapType(T.StringType(), T.StructType([
                T.StructField('lang_code', T.StringType(), True),
                T.StructField('value', T.StringType(), True),
                T.StructField('tag', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ])), True), True),
            T.StructField('street_info', T.MapType(T.StringType(), T.MapType(T.StringType(), T.StructType([
                T.StructField('lang_code', T.StringType(), True),
                T.StructField('value', T.StringType(), True),
                T.StructField('street_number', T.StringType(), True),
                T.StructField('tag', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ])), True), True),
            T.StructField('building_number', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('floor_number', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('room_number', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('house_number', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('others', T.MapType(T.StringType(), T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True), True),
        ]), True)
    ]), True),
    T.StructField('admin_info', T.StructType([
        T.StructField('zipcode', T.StructType([
            T.StructField('value', T.StringType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ]), True),
        T.StructField('admin_division', T.StructType([
            T.StructField('admin_division_1', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('admin_division_2', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('admin_division_3', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('admin_division_4', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('admin_division_5', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('admin_division_6', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('admin_division_7', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True),
            T.StructField('admin_division_8', T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('source_version', T.StringType(), True),
                T.StructField('confidence', T.IntegerType(), True)
            ]), True)
        ]), True),
    ]), True),
    T.StructField('location_info', T.StructType([
        T.StructField('center', T.StructType([
            T.StructField('latitude', T.FloatType(), True),
            T.StructField('longitude', T.FloatType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ]), True),
        T.StructField('geometry', T.StructType([
            T.StructField('value', T.StringType(), True),
            T.StructField('source_version', T.StringType(), True),
            T.StructField('confidence', T.IntegerType(), True)
        ]), True)
    ]), True),
    T.StructField('algorithm_version', T.MapType(T.StringType(), T.StringType()), True),
    T.StructField('extra_info', T.MapType(T.StringType(), T.ArrayType(T.StringType())), True),
    T.StructField('ctime', T.LongType(), True),
    T.StructField('mtime', T.LongType(), True),
    T.StructField('source', T.StringType(), True),
    T.StructField('region', T.StringType(), True),
    T.StructField('label', T.StringType(), True)
])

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

#################### 4.映射成information结构 ######################################
# 所有字段均放在 extra_info 中
user_insert_rdd_final = user_insert_rdd\
    .map(get_extra_info)\
    .map(unify_information_schema)\
    .toDF(schema=INFORMATION_SCHEMA)

################ 5.封装mq结构 ########################
userInsert = user_insert_rdd_final.select(F.to_json(F.struct(user_insert_rdd_final.columns)).alias("content_str"),
                    F.col('source'),
                    F.col("region"),
                    F.lit(GRASS_DATE).alias('grass_date'),
                    F.col("extra_info.full_raw_address")[0].alias('full_raw_address'))

################ 6.读历史数据 ########################
hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=user"
his = spark.read.parquet(hisPath)\
    .select(F.col('full_raw_address').alias('full_raw_address_his'))

################ 7.增量与历史求diff ########################
save_df = userInsert.join(his, (userInsert.full_raw_address == his.full_raw_address_his), 'left')\
    .filter('full_raw_address_his is null')\
    .select(userInsert.columns)
print("new data num: ", save_df.count())

#################### 8.写入hdfs ##########################
save_df.coalesce(5).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")

#################### 5.修复分区 ##########################
# spark.sql('''msck repair table dev_map_poi.stream_pipeline_ods_tmp''')