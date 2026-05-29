'''
Author: wei.hehw
Date: 2026-05-11 14:16:17
LastEditors: wei.hehw
LastEditTime: 2026-05-11 14:16:19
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
import logging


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


def flattenResult(dataFrame):
    newJson = '{"status":"OK","results":[{"address_components":[{"long_name":"3","short_name":"3","types":["street_number"]},{"long_name":"Worcella","short_name":"Worcella","types":["route"]},{"long_name":"Lubań","short_name":"Lubań","types":["locality","political"]},{"long_name":"lubański","short_name":"lubański","types":["administrative_area_level_2","political"]},{"long_name":"Dolnośląskie","short_name":"Dolnośląskie","types":["administrative_area_level_1","political"]},{"long_name":"Poland","short_name":"PL","types":["country","political"]},{"long_name":"59-800","short_name":"59-800","types":["postal_code"]}],"formatted_address":"Worcella 3, 59-800 Lubań, Poland","geometry":{"location":{"lat":51.1198792,"lng":15.2786233},"location_type":"ROOFTOP","viewport":{"northeast":{"lat":51.1212281802915,"lng":15.2799722802915},"southwest":{"lat":51.1185302197085,"lng":15.2772743197085}}},"place_id":"ChIJcfB6POnTCEcRZt9D2ll4wBs","types":["street_address"],"plus_code":{"compound_code":"479H+XC Luban, Poland","global_code":"9F3Q479H+XC"}}]}'
    df = spark.read.json(spark.sparkContext.parallelize([newJson]))
    return dataFrame.withColumn('tmp_result', F.from_json(F.col('google_result'), df.schema)) \
        .filter(F.col('tmp_result.status') == 'OK') \
        .withColumn('result_array', F.col('tmp_result.results')) \
        .withColumn('result', F.explode(F.col('result_array'))) \
        .drop('tmp_result', 'result_array')


@F.udf(returnType=T.StringType())
def getCountryCode(row):
    if row and 'address_components' in row:
        addressComponents = row['address_components']
        if addressComponents and len(addressComponents) > 0:
            for adc in addressComponents:
                if 'types' in adc:
                    types = adc['types']
                    if types != None:
                        for t in types:
                            if t == "country":
                                return adc['short_name'].upper()
    return ""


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
    # full_raw_address = ((x['formatted_address'].strip() if x['formatted_address'] else '') + ','
    #                     + REGION).lower()
    full_raw_address = x['formatted_address']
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
        'hash_key': x['hash_key'],
        'address_components_ori': x['address_components'],
        'geometry': x['geometry'],
        'plus_code': x['plus_code'],
        'types': x['types']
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

    #################### 1.读增量数据 ################################
    chongqi_gc = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_geocoding_requests_di/grass_date=" + GRASS_DATE
    chongqi_rgc = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_reverse_geocoding_requests_di/grass_date=" + GRASS_DATE
    chongqi_ac = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_mapsearch_bff_ac_gresp_di/grass_date=" + GRASS_DATE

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
    current_df = current_df.withColumn("region", getCountryCode(F.col("result")))
    # 过滤国家数据
    current_df = current_df.filter(f"region == '{REGION}'")
    # 只提取result字段中数据
    current_df = current_df.select([F.col("result.*"), F.col("region")])

    print("处理前数据量：", current_df.count())

    #################### 2.解析字段 ######################################
    from pyspark import StorageLevel

    google_insert_rdd = current_df.rdd \
        .map(lambda x: x.asDict(recursive=True)) \
        .map(get_location_info) \
        .map(get_hash_key) \
        .map(unify_ods_schema) \
        .persist(StorageLevel.MEMORY_AND_DISK)

    #################### 3.地址去重 ######################################
    google_insert_rdd = google_insert_rdd \
        .map(lambda record: (record['full_raw_address'], record)) \
        .reduceByKey(filter_duplicates) \
        .map(lambda x: x[1]) \
        .map(lambda x: fill_ad4_by_polygon(x, polygon_df)) \
        .persist(StorageLevel.MEMORY_AND_DISK)

    ################ 4.封装mq结构 ########################
    google_insert_rdd = spark.createDataFrame(google_insert_rdd)
    googleInsert = google_insert_rdd.select(F.to_json(F.struct(google_insert_rdd.columns)).alias("content_str"),
                                            F.lit(SOURCE).alias('source'),
                                            F.lit(REGION).alias("region"),
                                            F.lit(GRASS_DATE).alias('grass_date'),
                                            F.col('full_raw_address'))

    ################ 5.读历史数据 ########################
    hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=" + REGION + "/source=google"
    his = spark.read.parquet(hisPath) \
        .select(F.col('full_raw_address').alias('full_raw_address_his'))

    ################ 6.增量与历史求diff ########################
    save_df = googleInsert.join(his, (googleInsert.full_raw_address == his.full_raw_address_his), 'left') \
        .filter('full_raw_address_his is null') \
        .select(googleInsert.columns)
    print("处理后数据量：", save_df.count())

    #################### 7.写入hdfs ##########################
    save_df.coalesce(1).write.mode("append").partitionBy("region", "source", "grass_date").save(
        "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")