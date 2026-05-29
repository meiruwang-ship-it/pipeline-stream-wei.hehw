'''
Author: wei.hehw
Date: 2026-05-11 11:50:23
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:50:25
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
REGION='PH'
SOURCE_NEW = 'google'
LABEL = 'DAILY_UPDATE'

def flattenResult(dataFrame):
    newJson = '{"status":"OK","results":[{"address_components":[{"long_name":"3","short_name":"3","types":["street_number"]},{"long_name":"Worcella","short_name":"Worcella","types":["route"]},{"long_name":"Lubań","short_name":"Lubań","types":["locality","political"]},{"long_name":"lubański","short_name":"lubański","types":["administrative_area_level_2","political"]},{"long_name":"Dolnośląskie","short_name":"Dolnośląskie","types":["administrative_area_level_1","political"]},{"long_name":"Poland","short_name":"PL","types":["country","political"]},{"long_name":"59-800","short_name":"59-800","types":["postal_code"]}],"formatted_address":"Worcella 3, 59-800 Lubań, Poland","geometry":{"location":{"lat":51.1198792,"lng":15.2786233},"location_type":"ROOFTOP","viewport":{"northeast":{"lat":51.1212281802915,"lng":15.2799722802915},"southwest":{"lat":51.1185302197085,"lng":15.2772743197085}}},"place_id":"ChIJcfB6POnTCEcRZt9D2ll4wBs","types":["street_address"],"plus_code":{"compound_code":"479H+XC Luban, Poland","global_code":"9F3Q479H+XC"}}]}'
    df = spark.read.json(sc.parallelize([newJson]))
    return dataFrame.withColumn('tmp_result',F.from_json(F.col('google_result'),df.schema))\
                    .filter(F.col('tmp_result.status') == 'OK')\
                    .withColumn('result_array',F.col('tmp_result.results'))\
                    .withColumn('result',F.explode(F.col('result_array')))\
                    .drop('tmp_result','result_array')

@F.udf(returnType = T.StringType())

def getCountryCode(row):
    if row and 'address_components' in row:
        addressComponents = row['address_components']
        if addressComponents  and len(addressComponents) > 0:
            for adc in addressComponents:
                if 'types' in adc:
                    types = adc['types']
                    if types != None:
                        for t in types:
                            if t == "country":
                                return adc['short_name'].upper()
    return ""  

@F.udf(T.StringType())
def remove_google_plus_code(address: str) -> str:
    """
    Removes google plus code and any information in front of plus code from address
    If only want to find google plus code (without information in front, can use '[^+\s]*[+][a-zA-Z0-9]{2} ')
    """
    address = address.lower()
    address = address.replace('unnamed road, ', '')
    address = address.replace('unnamed road', '')
    
    address = re.sub(r'[" "]+', " ", address.replace(',',', '))
    pattern = re.compile(r"^[2-9cfghjmpqrvwx]{1,8}[+][2-9cfghjmpqrvwx]+[0]*[,]*$", re.I)
    
    for add in address.split(' '):
        if ((pattern.match(add) and len(add.replace('+','')) <= 15 and len(add.replace('+','')) > 10) or 
            (pattern.match(add) and len(add.replace('+','')) <= 10)):
            return "".join(address.split(add)).strip()
    return address

def get_location_info(x: dict) -> dict:
    latitude = None
    longitude = None
    if x['geometry'] and x['geometry']['location']:
        latitude = x['geometry']['location']['lat']
        longitude = x['geometry']['location']['lng']
    x['latitude'] = latitude
    x['longitude'] = longitude
    return deepcopy(x)

def get_hash_key(x: dict) -> dict:
    full_raw_address = ((x['formatted_address'].strip() if x['formatted_address'] else '') + ',' 
                        + REGION).lower()
    x['full_raw_address'] = full_raw_address
    x['hash_key'] = hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
    return deepcopy(x)
    
def unify_ods_schema(x: dict) -> dict:
    res = {
        'place_id': x['place_id'],
        'formatted_address': x['formatted_address'],
        'latitude': x['latitude'],
        'longitude': x['longitude'],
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

def get_extra_info(x: dict) -> dict:
    x['extra_info'] = {
        'place_id': [x['place_id']],
        'formatted_address': [x['formatted_address']],
        'latitude': [x['latitude']],
        'longitude': [x['longitude']],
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

#################### 1.读增量数据 ################################
# chongqi_gc_old = "hdfs://R2/projects/map_poi/hive/dev_map_poi/ods_geo_service__geocoding_requests/date=" + GRASS_DATE
# chongqi_gc = "hdfs://R2/projects/map_road/hdfs/prod/datalake/dw_map_poi/ods_google_gc_requests_di/date=" + GRASS_DATE
# chongqi_rgc = "hdfs://R2/projects/map_road/hdfs/prod/datalake/dw_map_poi/ods_google_rgc_requests_di/date=" + GRASS_DATE
# chongqi_ac = "hdfs://R2/projects/map_road/hdfs/prod/datalake/dw_map_poi/ods_google_ac_requests_di/date=" + GRASS_DATE

chongqi_gc = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_geocoding_requests_di/grass_date=" + GRASS_DATE
chongqi_rgc = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_reverse_geocoding_requests_di/grass_date=" + GRASS_DATE
chongqi_ac = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_mapsearch_bff_ac_gresp_di/grass_date=" + GRASS_DATE

# gcDFOld = spark.read.parquet(chongqi_gc_old)
# current_df = gcDFOld.select(F.col("google_result")) 
# try:
#     gcDF = spark.read.parquet(chongqi_gc)
#     gcDF1 = gcDF.select(F.col("google_result"))
#     current_df = current_df.union(gcDF1)
# except Exception as e:
#     print("An error occurred while reading 'chongqi_rgc':", str(e))
gcDF = spark.read.parquet(chongqi_gc)
current_df = gcDF.select(F.col("google_result"))
try:
    rgcDF = spark.read.parquet(chongqi_rgc)
    rgcDF1 = gcDF.select(F.col("google_result"))
    current_df = current_df.union(rgcDF1)
except Exception as e:
    print("An error occurred while reading 'chongqi_rgc':", str(e))
try:
    acDF = spark.read.parquet(chongqi_ac)
    acDF1 = acDF.select(F.col("google_result"))
    current_df = current_df.union(acDF1)
except Exception as e:
    print("An error occurred while reading 'chongqi_ac':", str(e))

current_df = current_df.transform(flattenResult)
# 增加country_code
current_df = current_df.withColumn("region",getCountryCode(F.col("result")))
# 过滤泰国数据
current_df = current_df.filter("region == 'PH'")
# 只提取result字段中数据
current_df = current_df.select([F.col("result.*"),F.col("region")]) 

#################### 2.解析字段 ######################################
from pyspark import StorageLevel
google_insert_rdd = current_df.rdd\
    .map(lambda x : x.asDict(recursive=True))\
    .map(get_location_info)\
    .map(get_hash_key)\
    .map(unify_ods_schema)\
    .persist(StorageLevel.MEMORY_AND_DISK)

#################### 3.地址去重 ######################################
google_insert_rdd = google_insert_rdd\
    .map(lambda record: (record['full_raw_address'], record))\
    .reduceByKey(filter_duplicates)\
    .map(lambda x: x[1])\
    .persist(StorageLevel.MEMORY_AND_DISK)

#################### 4.封装information结构 ######################################
google_insert_rdd_final = google_insert_rdd\
    .map(get_extra_info)\
    .map(unify_information_schema)\
    .toDF(schema=INFORMATION_SCHEMA)

################ 5.封装mq结构 ########################
googleInsert = google_insert_rdd_final.select(F.to_json(F.struct(google_insert_rdd_final.columns)).alias("content_str"),
                    F.col('source'),
                    F.col("region"),
                    F.lit(GRASS_DATE).alias('grass_date'),
                    F.col("extra_info.full_raw_address")[0].alias('full_raw_address'))

################ 6.读历史数据 ########################
hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=google"
his = spark.read.parquet(hisPath)\
    .select(F.col('full_raw_address').alias('full_raw_address_his'))

################ 7.增量与历史求diff ########################
save_df = googleInsert.join(his, (googleInsert.full_raw_address == his.full_raw_address_his), 'left')\
    .filter('full_raw_address_his is null')\
    .select(googleInsert.columns)

print("当日增量：", save_df.count())

#################### 8.写入hdfs ##########################
save_df.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")