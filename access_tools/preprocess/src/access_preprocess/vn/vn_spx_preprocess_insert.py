'''
Author: wei.hehw
Date: 2026-05-11 15:40:04
LastEditors: wei.hehw
LastEditTime: 2026-05-11 15:40:06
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
import datetime
from pyspark.sql.functions import when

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
        + (x['buyer_address_l3'] if x['buyer_address_l3'] else '') + ','\
        + (x['buyer_address_l4'] if x['buyer_address_l4'] else '') + ','\
        + REGION
    x['full_raw_address'] = full_raw_address
    x['hash_key'] = 'spx_' + hashlib.sha256(full_raw_address.encode('utf-8')).hexdigest()
    return deepcopy(x)

def unify_ods_schema(x: dict) -> dict:
    res = {
        'address': x['buyer_address'],
        'admin_division_1': x['buyer_address_l1'],
        'admin_division_2': x['buyer_address_l2'],
        'admin_division_3': x['buyer_address_l3'],
        'admin_division_4': x['buyer_address_l4'],
        'buyer_id': x['buyer_id'],
        'driver_id': x['lm_driver_id'],
        'id': x['hash_key'],
        'ori_id': '',
        'latitude': x['lm_driver_pin_lat'],
        'longitude': x['lm_driver_pin_lng'],
        'order_id': x['order_id'],
        'source_id': x['order_id'],
        'source_version': x['grass_date'],
        'zipcode': x['buyer_address_zipcode'],
        'grass_date': x['grass_date'],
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


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--region', type=str, required=False, help='region', default="ID")
    parser.add_argument('--grass_date', type=str, required=False, help='instance excute date', default="1970-12-32")
    parser.add_argument('--source', type=str, required=False, help='source', default="")
    args, unknown = parser.parse_known_args()
    GRASS_DATE = args.grass_date
    REGION = args.region
    SOURCE = args.source
    print("GRASS_DATE", GRASS_DATE)
    print("REGION", REGION)
    print("SOURCE", SOURCE)

    sc: SparkConf = SparkConf()
    scontext: SparkContext = SparkContext.getOrCreate()
    spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()


    #################### 1.读ods数据 ################################
    SQL = f'''
        select
            buyer_address_zipcode
            ,buyer_address_l1
            ,buyer_address_l2
            ,buyer_address_l3
            ,buyer_address_l4
            ,buyer_address
            ,lm_driver_pin_lat
            ,lm_driver_pin_lng
            ,grass_date
            ,buyer_id
            ,lm_driver_id
            ,order_id
        from 
        (
            select 
                buyer_address_zipcode
                ,buyer_address_l1
                ,buyer_address_l2
                ,buyer_address_l3
                ,buyer_address_l4
                ,buyer_address
                ,cast(lm_driver_pin_lat as double) lm_driver_pin_lat
                ,cast(lm_driver_pin_lng as double) lm_driver_pin_lng
                ,grass_date
                ,buyer_id
                ,lm_driver_id
                ,order_id
                ,row_number() over(partition by order_id order by grass_date desc) rn
            from spx_mart.dwd_spx_spsso_order_tracking_info_for_map_di_vn
            where grass_region="vn"
        ) t 
        where rn = 1
        and lm_driver_pin_lat != 0.0 
        and lm_driver_pin_lng != 0.0
        ;
        '''
    df = spark.sql(SQL)

    print("处理前数据量：", df.count())#1225757636

    #################### 2.解析字段 ######################################
    from pyspark import StorageLevel
    from copy import deepcopy
    import hashlib
    df_rdd = df.rdd\
        .map(lambda x : x.asDict(recursive=True))\
        .map(get_location_info)\
        .map(get_raw_address)\
        .map(unify_ods_schema)\
        .persist(StorageLevel.MEMORY_AND_DISK)
    #df_rdd.take(1)


    #################### 3.地址去重 ######################################
    df_rdd = df_rdd\
        .map(lambda record: (record['full_raw_address'], record))\
        .reduceByKey(filter_duplicates)\
        .map(lambda x: x[1])\
        .persist(StorageLevel.MEMORY_AND_DISK)
    #df_rdd.take(1)

    #print("去重后数据量：", df_rdd.count())

    ################ 4.封装mq结构 ########################
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
    schema = StructType([
        StructField("id", StringType(), nullable=True),
        StructField("ori_id", StringType(), nullable=True),
        StructField("driver_id", StringType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
        StructField("order_id", StringType(), nullable=True),
        StructField("buyer_id", StringType(), nullable=True),
        StructField("address", StringType(), nullable=True),
        StructField("admin_division_1", StringType(), nullable=True),
        StructField("admin_division_2", StringType(), nullable=True),
        StructField("admin_division_3", StringType(), nullable=True),
        StructField("zipcode", StringType(), nullable=True),
        StructField("source_id", StringType(), nullable=True),
        StructField("source_version", StringType(), nullable=True),
        StructField("full_raw_address", StringType(), nullable=True),
        StructField("hash_key", StringType(), nullable=True),
        StructField("region", StringType(), nullable=True),   
        StructField("source", StringType(), nullable=True),
        StructField("grass_date", StringType(), nullable=True) 
    ])

    import pyspark.sql.functions as F
    # 将RDD转换为DataFrame，并指定模式
    df_rdd = spark.createDataFrame(df_rdd, schema=schema)
    save_df = df_rdd.select(F.to_json(F.struct(df_rdd.columns)).alias("content_str"),
                        F.lit('spx_driver').alias('source'),
                        F.lit(REGION).alias("region"),
                        F.lit(GRASS_DATE).alias('grass_date'),
                        F.col('full_raw_address'))

    # #################### 7.写入hdfs ##########################
    # save_df.coalesce(100).write.mode("append").save("/projects/map_poi/hdfs/dev/wei.hehw/vn_spx_unique_data_20240228_2")

    ################ 7.读历史数据 ########################
    hisPath = "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=spx_driver"
    his = spark.read.parquet(hisPath)
    #his.show(1,False,True)
    JSON = '{\"address\":\"To 77B, kp Dong Chieu\",\"admin_division_1\":\"Bình Dương\",\"admin_division_2\":\"Thành Phố Dĩ An\",\"admin_division_3\":\"Phường Tân Đông Hiệp\",\"admin_division_4\":\"\",\"buyer_id\":\"0\",\"driver_id\":\"28991\",\"full_raw_address\":\"To 77B, kp Dong Chieu,Bình Dương,Thành Phố Dĩ An,Phường Tân Đông Hiệp,,VN\",\"grass_date\":\"2023-04-22\",\"hash_key\":\"spx_909c1fda2ae942e0dcaf950d7964286067c9c2fcbf1d9f08b8aaae3d2e803a79\",\"id\":\"SPXVN02636280630A_SPXVN02636280630A\",\"latitude\":10.918846,\"longitude\":106.7548822,\"order_id\":\"SPXVN02636280630A\",\"source_id\":\"SPXVN02636280630A\",\"source_version\":\"2022-10-29\",\"zipcode\":\"666666\"}'
    DF = spark.read.json(spark.sparkContext.parallelize([JSON]))
    df_his = his.withColumn('result',F.from_json(F.col('content_str'),DF.schema)).select(F.col('result.*'))
    #df_his.printSchema()

    ################ 8.过滤历史坐标不为空数据 ########################
    df_his1 = df_his.filter('latitude!="0.0" and longitude!="0.0"')
    #df_his1.count() #58150044

    df_his1 = df_his1.select('full_raw_address')\
        .withColumnRenamed('full_raw_address', 'full_raw_address_his')
    #df_his1.printSchema()

    ################ 9.增量与历史求diff ########################
    save_df = save_df.join(df_his1, (save_df.full_raw_address == df_his1.full_raw_address_his), 'left')\
        .filter('full_raw_address_his is null')\
        .select(save_df.columns)

    print("处理后数据量：", save_df.count())

    #################### 10.写入hdfs ##########################
    save_df.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")

