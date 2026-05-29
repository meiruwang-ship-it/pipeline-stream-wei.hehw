'''
Author: wei.hehw
Date: 2026-05-11 14:16:43
LastEditors: wei.hehw
LastEditTime: 2026-05-11 14:16:45
Description: 请填写简介
'''
import json
from copy import deepcopy
import pyspark.sql.types as T
import pyspark.sql.functions as F
from datetime import date, datetime, timedelta
from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext
import argparse

global YESTERDAY
import re
import hashlib
import argparse
import datetime
import logging
import argparse

import pandas as pd
import geopandas as gpd
from shapely import wkt
from pyspark.sql import SparkSession

from pyspark import SparkConf
import pyspark.sql.functions as F
from pyspark import StorageLevel
from shapely.geometry import Point
from copy import deepcopy
import json

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_user_exit_info(x: dict) -> dict:
    '''parse user address table extinfo'''
    x['parsed_extinfo'] = None
    x['parsed_geoinfo'] = None
    x['parsed_geocache'] = None
    x['user_verified'] = None
    x['user_adjusted'] = None
    x['geoinfo_confirm'] = None
    try:
        x['parsed_extinfo'] = json.loads(x.pop('_decoded_extinfo'))
        #x['parsed_geoinfo'] = json.loads(x['parsed_extinfo']['geoinfo'])
        x['parsed_geoinfo'] = x['parsed_extinfo']['geoinfo'] #20240711 update
        x['parsed_geocache'] = x['parsed_extinfo']['geocache']
        x['user_verified'] = x['parsed_geoinfo']['user_verified']
        x['user_adjusted'] = x['parsed_geoinfo']['user_adjusted']
        x['geoinfo_confirm'] = x['parsed_geoinfo']['geoinfo_confirm']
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


def get_admin_info(x: dict) -> dict:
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
    x['hash_key'] = hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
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
        'full_raw_address': x['full_raw_address'],
        'user_verified': x['user_verified'],
        'user_adjusted': x['user_adjusted'],
        'geoinfo_confirm': x['geoinfo_confirm'],
        'data_type': 'increment'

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

def load_polygon(spark: SparkSession):
    # 载入ad4轮廓数据
    path_polygon = '/projects/regdev_geo/poi/standardization_address/' \
                        + 'depends/shopee_official_gadm_mapping_polygon/region=ID/version=2022-09-15'
    polygon_df = spark.read.load(path_polygon)\
        .toPandas()[['admin_division_1', 'admin_division_2', 'admin_division_3',
                     'admin_division_4', 'geometry']]
    polygon_df = polygon_df[~pd.isnull(polygon_df['geometry'])]
    polygon_df = polygon_df[~pd.isna(polygon_df['geometry'])]
    polygon_df['geometry'] = polygon_df['geometry'].apply(lambda x: wkt.loads(x))
    return gpd.GeoDataFrame(polygon_df)

def fill_ad4_by_polygon(row: dict, polygon_df) -> dict:
    polygon_index = polygon_df['geometry'].sindex
    import json

    # data = json.loads(row['content_str'])
    data = row

    if "longitude" not in data or "latitude" not in data or  not data['longitude'] or not data['latitude']:
        data['admin_division_1_filled'] = ""
        data['admin_division_2_filled'] = ""
        data['admin_division_3_filled'] = ""
        data['admin_division_4_filled'] = ""
        # data_s = json.dumps(data)
        # row["content_str"] = data_s
        # return deepcopy(row)
        return deepcopy(data)

    longitude = data['longitude']
    latitude = data['latitude']
    if isinstance(longitude, str):
        longitude = float(longitude)
    if isinstance(latitude, str):
        latitude = float(latitude)
    location = Point(longitude,
                     latitude)
    targets_index = polygon_index.query(location)


    for _, index in enumerate(targets_index):
        if polygon_df.iloc[index, 4].contains(location):
            l1 = polygon_df.iloc[index, 0].lower()
            l2 = polygon_df.iloc[index, 1].lower()
            l3 = polygon_df.iloc[index, 2].lower()
            l4 = polygon_df.iloc[index, 3].lower()
            if l1:
                data['admin_division_1_filled'] = l1.title()
            if l2:
                data['admin_division_2_filled'] = l2.title()
            if l3:
                data['admin_division_3_filled'] = l3.title()
            if l4:
                data['admin_division_4_filled'] = l4.title()

    # data_s = json.dumps(data)
    # row["content_str"] = data_s
    return deepcopy(data)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--region', type=str, required=False, help='region', default="ID")

    # this grass_date 代表哪一天生产的数据，不代表数据来源
    parser.add_argument('--grass_date', type=str, required=False, help='instance excute date', default="1970-01-02")
    parser.add_argument('--source', type=str, required=False, help='source', default="")
    args, unknown = parser.parse_known_args()
    GRASS_DATE = args.grass_date
    REGION = args.region
    SOURCE = args.source
    print("GRASS_DATE", GRASS_DATE)
    print("REGION", REGION)
    print("SOURCE", SOURCE)

    if GRASS_DATE is None or len(GRASS_DATE) == 0:
        # 如果不设置改命令行参数，则采用前一天的时间，用来支持自动化例行调度
        day = datetime.date.today() - datetime.timedelta(days=1)
        GRASS_DATE = day.strftime("%Y-%m-%d")
    logger.info("GRASS_DATE:" + GRASS_DATE)

    sc: SparkConf = SparkConf()
    scontext: SparkContext = SparkContext.getOrCreate()
    spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()

    ####################0 load polygon ##############################
    polygon_df = load_polygon(spark)

    #################### 1.读ods数据 ################################
    # 每天处理T-1增量数据
    ods_df = spark \
        .sql(f'''
        select *
        from map_poi.ods_user_address_dim_tab_di_v3
        where grass_date = '{GRASS_DATE}'
        and region='{REGION}';

        ''')
    print("处理前数据量：", ods_df.count())

    #################### 2.解析字段 ######################################
    from pyspark import StorageLevel

    user_insert_rdd = ods_df.rdd \
        .map(lambda x: x.asDict(recursive=True)) \
        .map(parse_user_exit_info) \
        .map(get_location_info) \
        .map(get_admin_info) \
        .map(get_raw_address) \
        .map(unify_ods_schema) \
        .persist(StorageLevel.MEMORY_AND_DISK)

    #################### 3.地址去重 ######################################
    user_insert_rdd = user_insert_rdd \
        .map(lambda record: (record['full_raw_address'], record)) \
        .reduceByKey(filter_duplicates) \
        .map(lambda x: x[1]) \
        .map(lambda x: fill_ad4_by_polygon(x, polygon_df)) \
        .persist(StorageLevel.MEMORY_AND_DISK)
    # print("去重后数据量:", user_insert_rdd.count())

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
        StructField("user_verified", StringType(), nullable=True),
        StructField("user_adjusted", StringType(), nullable=True),
        StructField("geoinfo_confirm", StringType(), nullable=True),  
        StructField("data_type", StringType(), nullable=True),
        StructField("admin_division_1_filled", StringType(), nullable=True),
        StructField("admin_division_2_filled", StringType(), nullable=True),  
        StructField("admin_division_3_filled", StringType(), nullable=True),
        StructField("admin_division_4_filled", StringType(), nullable=True),
        StructField("full_raw_address", StringType(), nullable=True),
        StructField("region", StringType(), nullable=True),   
        StructField("source", StringType(), nullable=True),
        StructField("grass_date", StringType(), nullable=True) 
    ])

    # 将RDD转换为DataFrame，并指定模式
    user_insert_rdd = spark.createDataFrame(user_insert_rdd, schema=schema)


    userInsert = user_insert_rdd.select(F.to_json(F.struct(user_insert_rdd.columns)).alias("content_str"),
                                        F.lit(SOURCE).alias('source'),
                                        F.lit(REGION).alias("region"),
                                        F.lit(GRASS_DATE).alias('grass_date'),
                                        F.col('full_raw_address'))

    ################ 5.读历史数据 ########################
    # 来自累积数据，对应任务是https://datasuite.shopee.io/studio?project_code=map_poi&asset_id=5067161
    hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=" + REGION + "/source=user"
    print("历史路径:", hisPath)
    # his = spark.read.parquet(hisPath) \
    #     .select(F.col('full_raw_address').alias('full_raw_address_his'))

    # 读取历史数据，过滤出经纬度为0的记录 20250630
    JSON = r'''{"id":"200237995","unique_id":"f31b4d3ffd98e420e8af764a9e2ef62c9b840932e33c0eff282d1a8216c01ba2","userid":"1168147039","address":"18 Jembatan 3 Desa Daya Makmur (Blok D petak 7)","state":"SUMATERA SELATAN","city":"KAB. BANYUASIN","district":"MUARA PADANG","town":"","zipcode":"30975","latitude":-2.6018578,"longitude":105.1279055,"data_type":"increment","full_raw_address":"18 Jembatan 3 Desa Daya Makmur (Blok D petak 7),SUMATERA SELATAN,KAB. BANYUASIN,MUARA PADANG,,ID"}'''
    DF = spark.read.json(scontext.parallelize([JSON]))
    his = spark.read.parquet(hisPath)\
        .withColumn('result',F.from_json(F.col('content_str'),DF.schema))\
        .select(F.col('result.*'),F.col('content_str'))\
        .filter((F.col('latitude')!=0.0) & (F.col('longitude')!=0.0))\
        .select(F.col('full_raw_address').alias('full_raw_address_his'))

    ################ 6.增量与历史求diff ########################
    save_df = userInsert.join(his, (userInsert.full_raw_address == his.full_raw_address_his), 'left') \
        .filter('full_raw_address_his is null') \
        .select(userInsert.columns)

    print("处理后数据量:", save_df.count())

    #################### 7.写入hdfs ##########################
    save_df.coalesce(1).write.mode("append").partitionBy("region", "source", "grass_date").save(
        "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")

    # #################### 5.修复分区 ##########################
    # spark.sql('''msck repair table dev_map_poi.stream_pipeline_ods_tmp''')  